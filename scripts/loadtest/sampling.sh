# Sourced by test-capacity.sh. A scrape attempt is not a heartbeat.
init_sampling() {
  local src start
  start=$(date +%s)
  for src in stats postgres "${targets[@]}"; do
    echo "$start 0 0 0 0" > "$dir/sample.$src"
  done
}

check_sample_gap() {
  local gap=$(($2 - $1))
  if ((gap > 60 || gap < 0)); then
    echo "sample_gap_seconds=$gap from_epoch=$1 to_epoch=$2 source=${3:-unknown}" >> "$dir/sample_gaps"
  fi
}

record_sample() {
  local src=$1 ok=$2 now=${3:-$(date +%s)} last good attempts streak peak
  read -r last good attempts streak peak < "$dir/sample.$src"
  attempts=$((attempts + 1))
  if ((ok)); then
    check_sample_gap "$last" "$now" "$src"
    last=$now
    good=$((good + 1))
    streak=0
  else
    streak=$((streak + 1))
    if ((streak > peak)); then peak=$streak; fi
    echo "sample_failed source=$src consecutive=$streak epoch=$now" >&2
  fi
  echo "$last $good $attempts $streak $peak" > "$dir/sample.$src.tmp"
  mv "$dir/sample.$src.tmp" "$dir/sample.$src"
}

finish_sampling() {
  local src now=${1:-$(date +%s)} last good attempts streak peak failed=0
  if [[ ${mixed_traffic:-0} == 1 ]]; then
    for src in "${targets[@]}"; do
      if [[ ! -f "$dir/mixed.ok.$src" ]]; then
        echo "no_complete_mixed_sample source=$src" >&2
        failed=1
      fi
    done
  fi
  for src in stats postgres "${targets[@]}"; do
    read -r last good attempts streak peak < "$dir/sample.$src" || return 1
    check_sample_gap "$last" "$now" "$src"
    if ((good == 0)); then failed=1; last=never; fi
    echo "sample_health source=$src last_success=$last coverage=$good/$attempts consecutive_failures=$streak max_consecutive_failures=$peak"
  done
  if [[ -s "$dir/sample_gaps" ]]; then
    cat "$dir/sample_gaps" >&2
    return 1
  fi
  return "$failed"
}

bounded() {
  python3 -B scripts/loadtest/bounded.py "$@"
}

scrape_metrics() {
  if ! bounded 35 "${compose[@]}" exec -T postgres sh -c '
    for target do
      if body=$(wget -q -T 2 -O - "http://$target/metrics"); then
        echo "$target scrape_ok"
        echo "$body" | grep -E "^go_gc_duration_seconds|^go_sql_(wait_count_total|wait_duration_seconds_total|in_use_connections|max_open_connections)|^iot_(http_requests_total|kafka_consumer_lag|kafka_lag_sample_up|kafka_broker_reachable|kafka_consecutive_fetch_errors|kafka_last_fetch_timestamp_seconds|backlog_sample_up|backlog_records|backlog_oldest_seconds|device_worker_total|worker_component_up|pipeline_duration_seconds_(sum|count))" | sed "s/^/$target /"
      fi
    done' sh "${targets[@]}" > "$dir/metrics"; then
    : > "$dir/metrics"
  fi
  python3 -B scripts/loadtest/metrics.py "$dir/metrics" "$1" "${targets[@]}" > "$dir/checks"
}

# The first lag probe can predate group creation. Short traffic windows
# must not depend on whether the next 30-second probe happened to run yet.
wait_worker_metrics() {
  local deadline=$((SECONDS+45))
  while true; do
    scrape_metrics 0 || return 1
    if awk '/^(device-worker:|worker-)/ {seen++; if ($3 != 1 || $4 != "ok") bad=1}
            END {exit !(seen && !bad)}' "$dir/checks"; then
      return 0
    fi
    if ((SECONDS >= deadline)); then
      echo "Worker metrics unavailable before load" >&2
      cat "$dir/checks" >&2
      return 1
    fi
    sleep 2
  done
}

# The generator signals after registration, connection ramp and any backlog
# preparation. Keep the same sampling clock across the transition.
track_load_phase() {
  local line
  while IFS= read -r line || [[ -n "$line" ]]; do
    if [[ "$line" == mixed_start ]]; then
      : > "$dir/mixed.started"
    fi
    printf '%s\n' "$line"
  done
}

collect_metrics() {
  local target scraped ok health missing down mixed=0
  if [[ -f "$dir/mixed.started" ]]; then mixed=1; fi
  scrape_metrics "$mixed" || return 1
  while read -r target scraped ok health missing down; do
    echo "metric_check source=$target scrape=$scraped complete=$ok health=$health missing=$missing down=$down"
    record_sample "$target" "$ok"
    if [[ "$mixed" == 1 && "$ok" == 1 && ! -f "$dir/mixed.ok.$target" ]]; then
      : > "$dir/mixed.ok.$target"
    fi
  done < "$dir/checks"
  while IFS= read -r metric; do
    printf '%s\n' "$metric"
  done < "$dir/metrics"
}

collect_postgres() {
  local row
  if row=$(bounded 6 "${compose[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -XqAt -U iot -d iot -c "
      SET statement_timeout = '2s';
      SELECT 'postgres_io ' || json_build_object('checkpoints',cp.num_done,
        'checkpoint_write_ms',cp.write_time,'checkpoint_sync_ms',cp.sync_time,
        'client_relation_write_bytes',io.client_bytes,'bgwriter_buffers',bg.buffers_clean,
        'bgwriter_limit_hits',bg.maxwritten_clean,
        'wal_bytes',wal_bytes,'wal_fpi',wal_fpi,'wal_buffers_full',wal_buffers_full,
        'wal_unflushed_bytes',greatest(0,pg_wal_lsn_diff(pg_current_wal_insert_lsn(),pg_current_wal_flush_lsn())),
        'wal_write',wal_write,'wal_write_ms',wal_write_time,
        'wal_sync',wal_sync,'wal_sync_ms',wal_sync_time,
        'receipt_seq_scans',seq_scan,'receipt_seq_rows',seq_tup_read,
        'sessions',(SELECT sessions FROM pg_stat_database WHERE datname=current_database()),
        'blocked_transactions',(SELECT json_agg(json_build_object(
          'waiter',w.pid,'blocker',b.pid,'waiter_query_id',w.query_id,'blocker_query_id',b.query_id,
          'waiter_tx_ms',extract(epoch FROM now()-w.xact_start)*1000,
          'blocker_tx_ms',extract(epoch FROM now()-b.xact_start)*1000))
          FROM pg_stat_activity w CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) p(id)
          LEFT JOIN pg_stat_activity b ON b.pid=p.id
          WHERE w.wait_event_type='Lock' AND w.datname=current_database()),
        'active_waits',(SELECT json_object_agg(reason,n) FROM (
          SELECT coalesce(wait_event_type || '/' || wait_event,'running') reason,count(*) n FROM pg_stat_activity
          WHERE state='active' AND pid<>pg_backend_pid() GROUP BY 1) waits))
      FROM pg_stat_checkpointer cp CROSS JOIN pg_stat_wal CROSS JOIN pg_stat_user_tables
      CROSS JOIN pg_stat_bgwriter bg
      CROSS JOIN (SELECT sum(writes) FILTER (WHERE object='wal') wal_write,
                         sum(write_time) FILTER (WHERE object='wal') wal_write_time,
                         sum(fsyncs) FILTER (WHERE object='wal') wal_sync,
                         sum(fsync_time) FILTER (WHERE object='wal') wal_sync_time,
                         sum(write_bytes) FILTER (WHERE backend_type='client backend' AND object='relation') client_bytes
                  FROM pg_stat_io) io
      WHERE relid='telemetry_receipts'::regclass") && [[ $row == "postgres_io {"*"}" ]]; then
    echo "$row"
    record_sample postgres 1
  else
    record_sample postgres 0
  fi
}

monitor_diagnostics() {
  while sleep 5; do
    collect_postgres
    collect_metrics
  done
}
