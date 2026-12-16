#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export APP_IMAGE="${APP_IMAGE:-$(make -s image-name)}"
arch=$(docker image inspect "$APP_IMAGE" --format '{{.Architecture}}')
workers=${CAPACITY_WORKERS:-1}
export CAPACITY_PARTITIONS=${CAPACITY_PARTITIONS:-1}
if ! [[ $workers =~ ^[1-6]$ && $CAPACITY_PARTITIONS =~ ^[1-6]$ && $workers -le $CAPACITY_PARTITIONS ]]; then
  echo "Expected 1 <= CAPACITY_WORKERS <= CAPACITY_PARTITIONS <= 6" >&2
  exit 1
fi
echo "workers=$workers partitions=$CAPACITY_PARTITIONS"
dir=$(mktemp -d)
project="iot-capacity-$$-$(date +%s)"
monitor=""
compose=(docker compose -p "$project" -f deploy/e2e/compose.yml -f deploy/e2e/capacity.yml)
cleanup() {
  status=$?
  if [[ -n ${monitor:-} ]]; then
    kill "$monitor" 2>/dev/null || true
    wait "$monitor" 2>/dev/null || true
  fi
  "${compose[@]}" down --volumes --remove-orphans || status=1
  rm -rf "$dir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Each worker needs a distinct MQTT client ID, including on a single host.
services=(management-api telemetry-ingestor device-worker)
targets=(iot-core:9101 device-worker:8080)
if ((workers > 1)); then
  echo "services:" > "$dir/workers.yml"
  for ((i=2; i<=workers; i++)); do
    services+=("worker-$i")
    targets+=("worker-$i:8080")
    cat >> "$dir/workers.yml" <<EOF
  worker-$i:
    extends:
      file: compose.yml
      service: device-worker
    environment:
      EMQX_CLIENT_ID_SUFFIX: capacity-$i
      KAFKA_TOPIC_PARTITIONS: "$CAPACITY_PARTITIONS"
EOF
  done
  compose+=(-f "$dir/workers.yml")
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

runner="$project-generator"
(
  while true; do
    sleep 5
    ids=$(docker ps -q --filter "label=com.docker.compose.project=$project")
    [[ -n "$ids" ]] || exit 0
    # shellcheck disable=SC2086
    stats=$(docker stats --no-stream --format '{{.Name}} {{.MemPerc}} cpu={{.CPUPerc}} memory={{.MemUsage}} net={{.NetIO}} disk={{.BlockIO}}' $ids)
    echo "snapshot $(date -u +%FT%TZ)"
    printf '%s\n' "$stats" | sed 's/^/stats /'
    if awk '$2+0 >= 90 {stop=1} END {exit !stop}' <<<"$stats" || [[ $(df -Pk . | awk 'END{print $4}') -lt 15728640 ]]; then
      echo "Stopping load: container memory >= 90% or less than 15 GiB disk free" >&2
      docker stop --time 3 "$runner" >/dev/null
      exit 1
    fi
    "${compose[@]}" exec -T postgres sh -c '
      for target do
        wget -q -T 2 -O - "http://$target/metrics" | grep -E "^iot_(kafka_consumer_lag|kafka_lag_sample_up|backlog_sample_up|backlog_records|backlog_oldest_seconds|device_worker_total)" | sed "s/^/$target /" || true
      done' sh "${targets[@]}" || echo 'Metrics unavailable' >&2
  done
) &
monitor=$!
"${compose[@]}" run --name "$runner" --rm -T -v "$dir:/runner:ro" tests /runner/loadtest "$@"
