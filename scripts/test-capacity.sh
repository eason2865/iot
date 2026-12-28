#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export APP_IMAGE="${APP_IMAGE:-$(make -s image-name)}"
arch=$(docker image inspect "$APP_IMAGE" --format '{{.Architecture}}')
workers=${CAPACITY_WORKERS:-1}
ingestors=${CAPACITY_INGESTORS:-1}
export CAPACITY_PARTITIONS=${CAPACITY_PARTITIONS:-1}
if ! [[ $ingestors =~ ^[1-6]$ && $workers =~ ^[1-6]$ && $CAPACITY_PARTITIONS =~ ^([1-9]|1[0-2])$ && $workers -le $CAPACITY_PARTITIONS ]]; then
  echo "Expected 1..6 ingestors and workers, 1..12 partitions and at least one partition per worker" >&2
  exit 1
fi
export CAPACITY_MQUEUE=${CAPACITY_MQUEUE:-8192}
if ! [[ $CAPACITY_MQUEUE =~ ^[1-9][0-9]{0,4}$ ]]; then
  echo "Expected a bounded CAPACITY_MQUEUE between 1 and 99999" >&2
  exit 1
fi
export CAPACITY_MAILBOX=${CAPACITY_MAILBOX:-4096}
if ! [[ $CAPACITY_MAILBOX =~ ^[1-9][0-9]{0,4}$ ]]; then
  echo "Expected a bounded CAPACITY_MAILBOX between 1 and 99999" >&2
  exit 1
fi
export CAPACITY_INFLIGHT=${CAPACITY_INFLIGHT:-32}
if ! [[ $CAPACITY_INFLIGHT =~ ^[1-9][0-9]{0,4}$ ]] || ((CAPACITY_INFLIGHT > 65535)); then
  echo "Expected CAPACITY_INFLIGHT between 1 and 65535" >&2
  exit 1
fi
export CAPACITY_INGESTOR_POOL=${CAPACITY_INGESTOR_POOL:-10}
if ! [[ $CAPACITY_INGESTOR_POOL =~ ^([1-9]|10)$ ]]; then
  echo "Expected CAPACITY_INGESTOR_POOL between 1 and 10 connections per ingestor" >&2
  exit 1
fi
echo "workers=$workers partitions=$CAPACITY_PARTITIONS ingestors=$ingestors mqueue=$CAPACITY_MQUEUE mailbox=$CAPACITY_MAILBOX inflight=$CAPACITY_INFLIGHT ingestor_pool=$CAPACITY_INGESTOR_POOL"
dir=$(mktemp -d)
project="iot-capacity-$$-$(date +%s)"
monitor=""
compose=(docker compose -p "$project" -f deploy/e2e/compose.yml -f deploy/e2e/capacity.yml)
cleanup() {
  status=$?
  if [[ -n ${monitor:-} ]]; then
    kill "$monitor" 2>/dev/null || true
    wait "$monitor" 2>/dev/null || true
    check_sample_gap "$(cat "$dir/last_sample")" "$(date +%s)"
    if [[ -s "$dir/sample_gaps" ]]; then
      cat "$dir/sample_gaps" >&2
      status=1
    fi
    # Include the tail of short bursts even when the latency budget was exceeded.
    echo "final_metrics $(date -u +%FT%TZ)"
    collect_metrics
  fi
  # EMQX can close a subscriber without incrementing queue-drop counters.
  "${compose[@]}" logs --no-color emqx | awk '
    /check_oom_shutdown.*mailbox_overflow/ {overflow++}
    /dropped_msg_due_to_mqueue_is_full/ {drops++}
    END {
      printf "emqx mailbox_shutdown_logs=%d queue_full_logs=%d\n", overflow, drops
      if (overflow || drops) exit 1
    }' || status=1
  for target in "${targets[@]}"; do
    name="${target%:*}"
    restarts=$(docker inspect -f '{{.RestartCount}}' "$project-$name-1" 2>/dev/null || true)
    if [[ -n "$restarts" && "$restarts" != 0 ]]; then
      echo "$name restarted $restarts times" >&2
      status=1
    fi
  done
  if ((status != 0)); then
    "${compose[@]}" ps -a >&2 || true
    "${compose[@]}" logs --no-color --tail 500 kafka >&2 || true
    "${compose[@]}" logs --no-color --tail 30 >&2 || true
    "${compose[@]}" exec -T postgres psql -X -U iot -d iot -c \
      "SELECT status,count(*) FROM commands GROUP BY status" >&2 || true
  fi
  "${compose[@]}" down --volumes --remove-orphans || status=1
  rm -rf "$dir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Each MQTT subscriber needs a distinct client ID, including on a single host.
services=(management-api telemetry-ingestor device-worker)
targets=(management-api:9100 iot-core:9101 device-worker:8080 telemetry-ingestor:8080)
replicas="$dir/replicas.yml"
echo "services:" > "$replicas"
add_replicas() {
  local service=$1 prefix=$2 count=$3 i name restart=no
  for ((i=2; i<=count; i++)); do
    name="$prefix-$i"
    services+=("$name")
    if [[ $service == device-worker ]]; then
      restart=on-failure:3
    fi
    targets+=("$name:8080")
    cat >> "$replicas" <<EOF
  $name:
    extends:
      file: compose.yml
      service: $service
    restart: "$restart"
    logging: {driver: local, options: {max-size: "10m", max-file: "2"}}
    environment:
      EMQX_CLIENT_ID_SUFFIX: capacity-$name
      KAFKA_TOPIC_PARTITIONS: "$CAPACITY_PARTITIONS"
EOF
    if [[ $service == telemetry-ingestor ]]; then
      echo "      POSTGRES_MAX_OPEN_CONNS: \"$CAPACITY_INGESTOR_POOL\"" >> "$replicas"
    fi
  done
}
if ((workers > 1 || ingestors > 1)); then
  add_replicas device-worker worker "$workers"
  add_replicas telemetry-ingestor ingestor "$ingestors"
  compose+=(-f "$replicas")
fi

# Optional scheduler isolation on a single Docker host. This does not
# isolate memory, I/O, host scheduling or the VM from other workloads.
if [[ -n ${CAPACITY_RESERVED_CPUS:-} ]]; then
  cpus=$(docker info --format '{{.NCPU}}')
  if ! [[ $CAPACITY_RESERVED_CPUS =~ ^[1-9][0-9]?$ && $cpus =~ ^[0-9]+$ ]] || ((cpus <= CAPACITY_RESERVED_CPUS)); then
    echo 'CAPACITY_RESERVED_CPUS must leave at least one CPU for the platform' >&2
    exit 1
  fi
  first=$((cpus-CAPACITY_RESERVED_CPUS))
  echo "platform_cpus=0-$((first-1)) generator_cpus=$first-$((cpus-1))"
  {
    echo "services:"
    for service in postgres kafka tdengine iot-core emqx "${services[@]}"; do
      printf '  %s:\n    cpuset: "0-%d"\n' "$service" "$((first-1))"
    done
    printf '  tests:\n    cpuset: "%d-%d"\n' "$first" "$((cpus-1))"
  } > "$dir/cpus.yml"
  compose+=(-f "$dir/cpus.yml")
fi

mounts=(-v "$dir:/runner:ro")
if [[ -n ${CAPACITY_TRACE_DIR:-} ]]; then
  mkdir -m 700 "$CAPACITY_TRACE_DIR"
  mounts+=(-v "$(cd "$CAPACITY_TRACE_DIR" && pwd):/diagnostics" -e CAPACITY_TRACE=1)
fi
if [[ ${CAPACITY_ARCHIVE:-0} == 1 ]]; then
  "${compose[@]}" up -d --wait --wait-timeout 120 archive-store
  mounts+=(-e CAPACITY_ARCHIVE=1 -e S3_ENDPOINT=http://archive-store:8333 -e S3_ALLOW_HTTP=true
    -e S3_ARCHIVE_BUCKET=iot-telemetry-archive -e S3_ACCESS_KEY=release-test -e S3_SECRET_KEY=release-storage-only)
fi
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -o "$dir/loadtest" ./scripts/loadtest
"${compose[@]}" up -d --wait --wait-timeout 150 postgres kafka tdengine
"${compose[@]}" run --rm migrate
"${compose[@]}" up -d --wait --wait-timeout 150 iot-core emqx
"${compose[@]}" up -d "${services[@]}"
for service in "${services[@]}"; do
  "${compose[@]}" exec -T postgres sh -ec '
    for i in $(seq 1 60); do
      wget -q -T 2 -O /dev/null "http://$1:8080/readyz" 2>/dev/null && exit 0
      sleep 1
    done
    echo "$1 did not become ready" >&2
    exit 1
  ' sh "$service"
done

# /readyz intentionally allows degraded Kafka. Measure steady-state traffic
# only after both groups have assigned partitions to every configured Worker.
groups_ready() {
  "${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka:9092 --describe --all-groups --state --timeout 5000 |
    awk -v expected="$workers" '
      NF >= 3 && $(NF-1) == "Stable" && $NF == expected {
        if ($1 == "iot-device-worker-telemetry") telemetry=1
        if ($1 == "iot-device-worker-command") command=1
      }
      END {exit !(telemetry && command)}'
}
deadline=$((SECONDS+90))
until groups_ready; do
  if ((SECONDS >= deadline)); then
    echo "Kafka consumer groups did not stabilize" >&2
    exit 1
  fi
  sleep 1
done

runner="$project-generator"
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
  "${compose[@]}" exec -T postgres sh -c '
    for target do
      wget -q -T 2 -O - "http://$target/metrics" | grep -E "^go_gc_duration_seconds|^go_sql_(wait_count_total|wait_duration_seconds_total|in_use_connections|max_open_connections)|^iot_(kafka_consumer_lag|kafka_lag_sample_up|kafka_broker_reachable|kafka_consecutive_fetch_errors|kafka_last_fetch_timestamp_seconds|backlog_sample_up|backlog_records|backlog_oldest_seconds|device_worker_total|worker_component_up|pipeline_duration_seconds_(sum|count))" | sed "s/^/$target /" || true
    done' sh "${targets[@]}" | while IFS= read -r metric; do
      # Compose can split a line across chunks. Keep generator output
      # from landing in the middle of a Prometheus sample.
      printf '%s\n' "$metric"
    done || echo 'Metrics unavailable' >&2
}
source scripts/loadtest/sampling.sh
date +%s > "$dir/last_sample"
(
  previous=$(cat "$dir/last_sample")
  # Do not leave a day-long run unguarded if Docker stats fails.
  trap 'docker stop --time 3 "$runner" >/dev/null 2>&1 || true' ERR
  while true; do
    sleep 5
    ids=$(docker ps -q --filter "label=com.docker.compose.project=$project")
    [[ -n "$ids" ]] || exit 0
    # shellcheck disable=SC2086
    stats=$(docker stats --no-stream --format '{{.Name}} {{.MemPerc}} cpu={{.CPUPerc}} memory={{.MemUsage}} net={{.NetIO}} disk={{.BlockIO}}' $ids)
    free_kib=$(df -Pk . | awk 'END{print $4}')
    current=$(date +%s)
    check_sample_gap "$previous" "$current"
    previous=$current
    echo "$current" > "$dir/sample.tmp"
    mv "$dir/sample.tmp" "$dir/last_sample"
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
      docker stop --time 3 "$runner" >/dev/null
      exit 1
    fi
    "${compose[@]}" exec -T postgres psql -XqAt -U iot -d iot -c "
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
      WHERE relid='telemetry_receipts'::regclass" || echo 'PostgreSQL counters unavailable' >&2
    collect_metrics
  done
) &
monitor=$!
"${compose[@]}" run --name "$runner" --rm -T "${mounts[@]}" tests /runner/loadtest "$@"
