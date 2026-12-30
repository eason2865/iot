#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export CAPACITY_COMMIT_DELAY_US=${CAPACITY_COMMIT_DELAY_US:-0}
if ! [[ $CAPACITY_COMMIT_DELAY_US =~ ^(0|[1-9][0-9]{0,4}|100000)$ ]]; then
  echo 'Expected CAPACITY_COMMIT_DELAY_US between 0 and 100000 microseconds' >&2
  exit 1
fi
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
    kill "$monitor" "$diagnostics" 2>/dev/null || true
    wait "$monitor" 2>/dev/null || true
    wait "$diagnostics" 2>/dev/null || true
    if [[ -f "$dir/monitor_failed" ]]; then status=1; fi
    echo "final_metrics $(date -u +%FT%TZ)"
    if collect_stats; then record_sample stats 1; else status=1; fi
    collect_postgres
    collect_metrics || status=1
    finish_sampling || status=1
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
  "${compose[@]}" exec -T -e 'KAFKA_HEAP_OPTS=-Xms16m -Xmx128m -XX:ActiveProcessorCount=2' kafka /opt/kafka/bin/kafka-consumer-groups.sh \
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
source scripts/loadtest/sampling.sh
source scripts/loadtest/guard.sh
mixed_traffic=0
for arg in "$@"; do
  case "$arg" in -mixed|--mixed|-mixed=*|--mixed=*) mixed_traffic=1 ;; esac
done
wait_worker_metrics
init_sampling
mounts+=(-e CAPACITY_HEARTBEAT=/runner/sample.stats)
monitor_diagnostics &
diagnostics=$!
guard_capacity &
monitor=$!
"${compose[@]}" run --name "$runner" --rm -T "${mounts[@]}" tests /runner/loadtest "$@" | track_load_phase
