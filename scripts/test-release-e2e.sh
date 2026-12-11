#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export APP_IMAGE="${APP_IMAGE:-$(make -s image-name)}"
arch=$(docker image inspect "$APP_IMAGE" --format '{{.Architecture}}')
test_dir=$(mktemp -d)
compose=(docker compose -p "iot-release-$$" -f deploy/e2e/compose.yml)

cleanup() {
  status=$?
  if ((status != 0)); then
    "${compose[@]}" ps -a >&2
    "${compose[@]}" logs --no-color --tail 60 >&2
  fi
  "${compose[@]}" unpause kafka >/dev/null 2>&1 || true
  "${compose[@]}" down --volumes --remove-orphans
  rm -rf "$test_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for package in internal/platform cmd/dlq-replay; do
  GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -o "$test_dir/${package##*/}.test" "./$package"
done

"${compose[@]}" up -d --wait --wait-timeout 150 postgres
"${compose[@]}" run --rm migrate
wait_ready() {
  local service=$1
  "${compose[@]}" exec -T postgres sh -ec '
    for i in $(seq 1 60); do
      wget -q -T 2 -O /dev/null "http://$1:8080/readyz" && exit 0
      sleep 1
    done
    echo "$1 did not become ready" >&2
    exit 1
  ' sh "$service"
}
cold_test() {
  "${compose[@]}" run --rm -T -e IOT_COLD_START=1 -v "$test_dir:/tests:ro" tests /tests/platform.test -test.run "^$1$" -test.v -test.timeout 2m
}

"${compose[@]}" up -d device-worker
cold_test TestColdStartOfflineAlarmWithoutEMQX
"${compose[@]}" up -d --wait --wait-timeout 150 iot-core emqx
"${compose[@]}" up -d management-api telemetry-ingestor
wait_ready management-api
wait_ready telemetry-ingestor
cold_test TestColdStartIngestorWithoutKafka
cold_test TestColdStartInboxRecoversAfterDeviceLock
cold_test TestColdStartCoreWithoutKafka
cold_test TestColdStartDeadLettersLeaveInboxAvailable
"${compose[@]}" up -d --force-recreate --no-deps telemetry-ingestor
wait_ready telemetry-ingestor
"${compose[@]}" up -d --wait --wait-timeout 150 kafka
wait_ready device-worker
cold_test TestColdStartDeadLettersReachKafkaAfterRestart
cold_test TestColdStartWorkerWithoutTDengine
cold_test TestPrepareRunningKafkaOutage
"${compose[@]}" stop device-worker
"${compose[@]}" pause kafka
"${compose[@]}" up -d --force-recreate --no-deps device-worker
wait_ready device-worker
cold_test TestMQTTDuringRunningKafkaOutage
"${compose[@]}" unpause kafka
"${compose[@]}" up -d --wait --wait-timeout 150 tdengine
cold_test TestColdStartSinkRecovery

for suite in platform dlq-replay; do
  "${compose[@]}" run --rm -T -v "$test_dir:/tests:ro" tests "/tests/$suite.test" \
    -test.run '^TestE2E' -test.v -test.timeout 5m
done

"${compose[@]}" stop emqx
"${compose[@]}" up -d --force-recreate --no-deps device-worker
cold_test TestCompensationWhileMQTTOffline
