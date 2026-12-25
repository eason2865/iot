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
  "${compose[@]}" down --volumes --remove-orphans || status=1
  rm -rf "$test_dir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for package in internal/acceptance internal/pipeline internal/telemetry/tdengine cmd/dlq-replay scripts/loadtest; do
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
capture() {
  local package="internal/$1"
  case "$1" in
    dlq-replay) package=cmd/dlq-replay ;;
    loadtest) package=scripts/loadtest ;;
    tdengine) package=internal/telemetry/tdengine ;;
  esac
  tee "$test_dir/results.log"
  if [[ -n ${IOT_TEST_EVENTS:-} ]]; then
    go tool test2json -p "iot/$package" < "$test_dir/results.log" >> "$IOT_TEST_EVENTS/$1.jsonl"
  fi
  if grep -Eq '^[[:space:]]*--- SKIP:' "$test_dir/results.log"; then
    echo "Unexpected skip in $package" >&2
    return 1
  fi
}
require_passes() {
  local name
  for name in "$@"; do
    if ! awk -v name="$name" '$1 == "---" && $2 == "PASS:" && $3 == name { passed=1 } END { exit !passed }' "$test_dir/results.log"; then
      echo "Expected release test did not pass: $name" >&2
      return 1
    fi
  done
}
cold_test() {
  local name=$1 suite=${2:-acceptance}
  "${compose[@]}" run --rm -T -e IOT_COLD_START=1 -v "$test_dir:/tests:ro" tests "/tests/$suite.test" -test.run "^$name$" -test.v -test.timeout 2m | capture "$suite"
  require_passes "$name"
}
suite_test() {
  local suite=$1
  shift
  "${compose[@]}" run --rm -T -v "$test_dir:/tests:ro" tests "/tests/$suite.test" \
    -test.run '^TestE2E' -test.v -test.timeout 5m | capture "$suite"
  require_passes "$@"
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

suite_test acceptance TestE2ELoadMultiTenantMultiDevice TestE2ESchemeTelemetryCommandAck \
  TestE2EDeviceReceiptsDistinguishRejectedSamples TestE2ETelemetryCompensation TestE2ECompensateLargePayloads
suite_test dlq-replay TestE2EBatchReplaySkipsPermanentRecords TestE2EAckReplayPostgres

"${compose[@]}" stop emqx
"${compose[@]}" up -d --force-recreate --no-deps device-worker
cold_test TestCompensationWhileMQTTOffline

"${compose[@]}" up -d --wait --wait-timeout 150 ack-test-broker
cold_test TestMQTTResultRecoveryAfterWorkerReplacement pipeline
"${compose[@]}" run --rm -T -v "$test_dir:/tests:ro" tests /tests/loadtest.test \
  -test.run '^TestRepeatedDeliveryAcrossMQTTWindows$' -test.v -test.timeout 1m | capture loadtest
require_passes TestRepeatedDeliveryAcrossMQTTWindows

# Use the private network and the same isolated schemas as the database tests.
"${compose[@]}" up -d --wait --wait-timeout 120 archive-store
storage_tests=(TestVerifiedArchiveRetainsOnlyReceipt TestHistorySurvivesVerifiedRawEviction TestArchiveCoverageIsDeviceScoped TestPartitionPreparationAndArchiveMonitoring
  TestRejectionRetentionKeepsDecisionAfterPayloadRemoval TestReplayLocatesOriginalMonth
  TestCompensateSameMillisecondBatch TestReleaseSkipsReassignedLease TestQueuedReceiptsShareOneSinkRequest)
"${compose[@]}" run --rm -T -v "$test_dir:/tests:ro" \
  -e 'IOT_TDENGINE_TEST_DSN=root:taosdata@http(tdengine:6041)/' \
  -e IOT_KAFKA_TEST_BROKERS=kafka:9092 -e IOT_TEST_LOCAL_S3=1 -e S3_ENDPOINT=http://archive-store:8333 -e S3_ALLOW_HTTP=true \
  -e S3_ARCHIVE_BUCKET=iot-telemetry-archive -e S3_ACCESS_KEY=release-test -e S3_SECRET_KEY=release-storage-only \
  tests /tests/pipeline.test -test.run "^($(IFS='|'; echo "${storage_tests[*]}"))$" -test.v -test.timeout 3m | capture pipeline
require_passes "${storage_tests[@]}"

"${compose[@]}" run --rm -T -v "$test_dir:/tests:ro" \
  -e 'IOT_TDENGINE_TEST_DSN=root:taosdata@http(tdengine:6041)/' \
  tests /tests/tdengine.test -test.run '^TestTDengineTimestampRoundTripIgnoresSessionTimezone$' -test.v -test.timeout 1m | capture tdengine
require_passes TestTDengineTimestampRoundTripIgnoresSessionTimezone
