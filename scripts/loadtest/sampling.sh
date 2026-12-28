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
  echo "$last $good $attempts $streak $peak" > "$dir/sample.tmp"
  mv "$dir/sample.tmp" "$dir/sample.$src"
}

finish_sampling() {
  local src now=${1:-$(date +%s)} last good attempts streak peak failed=0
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

# Docker stats includes active file cache. Count dirty pages, shared memory
# and kernel charges against the budget, but not clean file cache.
storage_memory() {
  docker exec "$project-$1-1" sh -ec '
    cd /sys/fs/cgroup
    cat memory.current memory.max memory.stat cpu.stat
    for kind in cpu io; do
      if [ -r "$kind.pressure" ]; then
        sed -n "s/^some .*total=/${kind}_some_us /p" "$kind.pressure"
      fi
    done
  ' | awk '
    NR == 1 { used=$1 }
    NR == 2 { limit=$1 }
    NR > 2 { m[$1]=$2 }
    END {
      if (limit+0 <= 0 || used+0 <= 0 || !("active_file" in m && "inactive_file" in m &&
         "file_dirty" in m && "file_writeback" in m)) exit 1
      cache=m["active_file"]+m["inactive_file"]-m["file_dirty"]-m["file_writeback"]
      if (cache < 0) cache=0
      if (cache > used) exit 1
      printf "%.2f anon=%d shmem=%d clean_file=%.0f",100*(used-cache)/limit,m["anon"],m["shmem"],cache
      if ("nr_throttled" in m) printf " nr_throttled=%s throttled_usec=%s",m["nr_throttled"],m["throttled_usec"]
      if ("cpu_some_us" in m) printf " cpu_some_us=%s",m["cpu_some_us"]
      if ("io_some_us" in m) printf " io_some_us=%s",m["io_some_us"]
    }'
}
collect_metrics() {
  local target ok complete=0
  if "${compose[@]}" exec -T postgres sh -c '
    for target do
      if body=$(wget -q -T 2 -O - "http://$target/metrics"); then
        echo "$body" | grep -E "^go_gc_duration_seconds|^go_sql_(wait_count_total|wait_duration_seconds_total|in_use_connections|max_open_connections)|^iot_(kafka_consumer_lag|kafka_lag_sample_up|kafka_broker_reachable|kafka_consecutive_fetch_errors|kafka_last_fetch_timestamp_seconds|backlog_sample_up|backlog_records|backlog_oldest_seconds|device_worker_total|worker_component_up|pipeline_duration_seconds_(sum|count))" | sed "s/^/$target /"
      fi
    done' sh "${targets[@]}" > "$dir/metrics"; then
    complete=1
  fi
  for target in "${targets[@]}"; do
    ok=0
    if ((complete)) && grep -q "^$target go_gc_duration_seconds_count [0-9]" "$dir/metrics"; then
      ok=1
    fi
    record_sample "$target" "$ok"
  done
  while IFS= read -r metric; do
    printf '%s\n' "$metric"
  done < "$dir/metrics"
}

collect_postgres() {
  local row
  if row=$("${compose[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -XqAt -U iot -d iot -c "
      SET statement_timeout = '2s';
      SELECT 'postgres_io ' || json_build_object('checkpoints',cp.num_done,
        'checkpoint_write_ms',cp.write_time,'checkpoint_sync_ms',cp.sync_time,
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
      CROSS JOIN (SELECT sum(writes) wal_write, sum(write_time) wal_write_time,
                         sum(fsyncs) wal_sync, sum(fsync_time) wal_sync_time
                  FROM pg_stat_io WHERE object='wal') io
      WHERE relid='telemetry_receipts'::regclass") && [[ $row == "postgres_io {"*"}" ]]; then
    echo "$row"
    record_sample postgres 1
  else
    record_sample postgres 0
  fi
}

collect_stats() {
  local ids stats free_kib target pg_memory kafka_memory
  ids=$(docker ps -q --filter "label=com.docker.compose.project=$project") || return 1
  [[ -n "$ids" ]] || return 1
  # shellcheck disable=SC2086
  stats=$(docker stats --no-stream --format '{{.Name}} {{.MemPerc}} cpu={{.CPUPerc}} memory={{.MemUsage}} net={{.NetIO}} disk={{.BlockIO}}' $ids) || return 1
  free_kib=$(df -Pk . | awk 'END{print $4}') || return 1
  for target in postgres kafka tdengine emqx "${targets[@]}"; do
    grep -q "^$project-${target%:*}-1 [0-9.]*% " <<<"$stats" || return 1
  done
  echo "snapshot $(date -u +%FT%TZ) disk_free_kib=$free_kib"
  printf '%s\n' "$stats" | sed 's/^/stats /'
  pg_memory=$(storage_memory postgres 2>/dev/null || true)
  kafka_memory=$(storage_memory kafka 2>/dev/null || true)
  echo "postgres_memory_percent=${pg_memory:-unavailable}"
  echo "kafka_memory_percent=${kafka_memory:-unavailable}"
  if awk -v project="$project" -v pg="$pg_memory" -v broker="$kafka_memory" '
    BEGIN {mem[project "-postgres-1"]=pg; mem[project "-kafka-1"]=broker}
    (mem[$1]!="" ? mem[$1]+0 : $2+0) >= 90 {stop=1}
    END {exit !stop}' <<<"$stats" || ((free_kib < 15728640)); then
    echo "Stopping load: container memory >= 90% or less than 15 GiB disk free" >&2
    return 1
  fi
}

collect_snapshot() {
  if ! collect_stats; then
    record_sample stats 0
    return 1
  fi
  record_sample stats 1
  collect_postgres
  collect_metrics
}

monitor_capacity() {
  # Do not leave a run unguarded if resource monitoring fails.
  trap 'touch "$dir/monitor_failed"; docker stop --time 3 "$runner" >/dev/null 2>&1 || true' ERR
  while true; do
    sleep 5
    collect_snapshot
  done
}
