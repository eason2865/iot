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
    for src in postgres "${targets[@]}"; do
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

# Like the resource guard, address the disposable container directly. Avoid
# starting the Compose plugin and resolving all overlays on every probe.
scrape_metrics() {
  if ! bounded 35 docker exec "$project-postgres-1" sh -c '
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
    elif [[ "$line" == mixed_end ]]; then
      : > "$dir/mixed.ended"
    fi
    printf '%s\n' "$line"
  done
}

# The entire probe must fit between the ramp and reconnect. A successful
# scrape in cleanup cannot compensate for a missing measurement under load.
record_mixed_sample() {
  if [[ "$2" == 1 && ! -f "$dir/mixed.ended" && ! -f "$dir/mixed.ok.$1" ]]; then
    : > "$dir/mixed.ok.$1"
  fi
}

collect_metrics() {
  local target scraped ok health missing down mixed=0
  if [[ -f "$dir/mixed.started" ]]; then mixed=1; fi
  scrape_metrics "$mixed" || return 1
  while read -r target scraped ok health missing down; do
    echo "metric_check source=$target scrape=$scraped complete=$ok health=$health missing=$missing down=$down"
    record_sample "$target" "$ok"
    if [[ "$ok" == 1 ]]; then record_mixed_sample "$target" "$mixed"; fi
  done < "$dir/checks"
  while IFS= read -r metric; do
    printf '%s\n' "$metric"
  done < "$dir/metrics"
}

# A timed-out HTTP auth request can also produce an authentication_failure.
# Count the two log events separately, without printing client identities.
summarize_emqx() {
  awk '
    /check_oom_shutdown.*mailbox_overflow/ {overflow++}
    /dropped_msg_due_to_mqueue_is_full/ {drops++}
    /msg: http_connector_do_request_failed/ && /authn:http/ && /reason: timeout/ {timeouts++}
    /msg: authentication_failure/ {failures++}
    END {
      printf "emqx mailbox_shutdown_logs=%d queue_full_logs=%d auth_http_timeout_logs=%d authentication_failure_logs=%d\n", overflow, drops, timeouts, failures
      if (overflow || drops) exit 1
    }'
}

# Docker's guest can have plenty of cache while the host pages out the VM.
# Keep the last good sample in the run directory so cleanup can continue
# the diagnostic subprocess's series even after a failed PostgreSQL probe.
parse_swap() {
  awk -v size="$1" -v epoch="$2" -v state="$dir/host_swap" '
    $1=="Swapins:"  || $1=="pswpin"  {ins=$2}
    $1=="Swapouts:" || $1=="pswpout" {outs=$2}
    END {
      if (size+0<=0 || epoch+0<=0 || ins !~ /^[0-9]+[.]?$/ || outs !~ /^[0-9]+[.]?$/) exit 1
      now=int(epoch*1000)
      ins*=size
      outs*=size
      printf "host_swap in_bytes=%.0f out_bytes=%.0f epoch_ms=%.0f", ins, outs, now
      if ((getline < state)==1 && NF==3 && now>$1 && ins>=$2 && outs>=$3)
        printf " interval_ms=%.0f delta_in_bytes=%.0f delta_out_bytes=%.0f", now-$1, ins-$2, outs-$3
      printf "\n"
      close(state)
      printf "%.0f %.0f %.0f\n", now, ins, outs > state
    }'
}

collect_host_swap() {
  local epoch
  if [[ -z ${swap_page_size:-} ]]; then
    swap_page_size=$(getconf PAGESIZE) || return 1
  fi
  epoch=$(date +%s.%N) || return 1
  if [[ -r /proc/vmstat ]]; then
    parse_swap "$swap_page_size" "$epoch" < /proc/vmstat
  elif command -v vm_stat >/dev/null; then
    vm_stat | parse_swap "$swap_page_size" "$epoch"
  else
    return 1
  fi
}

collect_postgres() {
  local row mixed=0
  if [[ -f "$dir/mixed.started" ]]; then mixed=1; fi
  collect_host_swap || echo "host_swap unavailable"
  if row=$(bounded 6 docker exec "$project-postgres-1" psql -v ON_ERROR_STOP=1 -XqAt -U iot -d iot -c "
      SET statement_timeout = '2s';
      SELECT 'postgres_io ' || json_build_object('epoch_ms',floor(extract(epoch FROM statement_timestamp())*1000)::bigint,
        'checkpoints',cp.num_done,'checkpoints_requested',cp.num_requested,
        'commit_delay_us',(SELECT setting::int FROM pg_settings WHERE name='commit_delay'),
        'commit_siblings',current_setting('commit_siblings')::int,
        'fsync',current_setting('fsync'),'synchronous_commit',current_setting('synchronous_commit'),
        'full_page_writes',current_setting('full_page_writes'),
        'checkpoint_write_ms',cp.write_time,'checkpoint_sync_ms',cp.sync_time,
        'client_relation_write_bytes',io.client_bytes,'client_relation_write_ms',io.client_write_ms,
        'client_relation_read_ms',io.client_read_ms,'client_relation_extend_ms',io.client_extend_ms,
        'bgwriter_buffers',bg.buffers_clean,
        'bgwriter_limit_hits',bg.maxwritten_clean,
        'wal_bytes',wal_bytes,'wal_fpi',wal_fpi,'wal_fpi_bytes',wal_fpi_bytes,'wal_buffers_full',wal_buffers_full,
        'wal_unflushed_bytes',greatest(0,pg_wal_lsn_diff(pg_current_wal_insert_lsn(),pg_current_wal_flush_lsn())),
        'wal_write',wal_write,'wal_write_ms',wal_write_time,
        'wal_sync',wal_sync,'wal_sync_ms',wal_sync_time,
        'wal_init_bytes',wal_init_bytes,'wal_init_write',wal_init_write,'wal_init_write_ms',wal_init_write_time,
        'wal_init_sync',wal_init_sync,'wal_init_sync_ms',wal_init_sync_time,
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
      CROSS JOIN (SELECT sum(writes) FILTER (WHERE context='normal') wal_write,
                         sum(write_time) FILTER (WHERE context='normal') wal_write_time,
                         sum(fsyncs) FILTER (WHERE context='normal') wal_sync,
                         sum(fsync_time) FILTER (WHERE context='normal') wal_sync_time,
                         sum(write_bytes) FILTER (WHERE context='init') wal_init_bytes,
                         sum(writes) FILTER (WHERE context='init') wal_init_write,
                         sum(write_time) FILTER (WHERE context='init') wal_init_write_time,
                         sum(fsyncs) FILTER (WHERE context='init') wal_init_sync,
                         sum(fsync_time) FILTER (WHERE context='init') wal_init_sync_time
                  FROM pg_stat_io WHERE object='wal') wal
      CROSS JOIN (SELECT sum(write_bytes) client_bytes, sum(write_time) client_write_ms,
                         sum(read_time) client_read_ms, sum(extend_time) client_extend_ms
                  FROM pg_stat_io WHERE backend_type='client backend' AND object='relation') io
      WHERE relid='telemetry_receipts'::regclass") && [[ $row == "postgres_io {"*"}" ]]; then
    echo "$row"
    record_sample postgres 1
    record_mixed_sample postgres "$mixed"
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
