#!/usr/bin/env bash
set -euo pipefail
dir=$(mktemp -d)
started=0
cleanup() {
  local rc=$?
  if ((started)); then
    "${stack[@]}" down --volumes --remove-orphans || rc=1
  fi
  rm -rf "$dir"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ ${1:-} == --benchmark-archive ]]; then
  export ARCHIVE_BATCHES=${ARCHIVE_BATCHES:-10}
  if ! [[ ${ARCHIVE_WRITERS:-1} =~ ^[1-4]$ ]]; then
    echo "ARCHIVE_WRITERS must be between 1 and 4" >&2
    exit 1
  fi
  if ! [[ ${ARCHIVE_MIB_PER_SECOND:-0} =~ ^(0|[1-9][0-9]*)$ ]] || [[ ${ARCHIVE_WORKLOAD:-} == write && ${ARCHIVE_MIB_PER_SECOND:-0} != 0 ]]; then
    echo "ARCHIVE_MIB_PER_SECOND requires a nonnegative integer and archive work" >&2
    exit 1
  fi
  if [[ ${ARCHIVE_REQUIRE_RATE:-0} != 0 ]]; then
    if [[ $ARCHIVE_REQUIRE_RATE != 1 || ! ${ARCHIVE_WORKLOAD:-} =~ ^(mixed|write)$ ]]; then
      echo "Use ARCHIVE_REQUIRE_RATE=1 with ARCHIVE_WORKLOAD=write or mixed" >&2
      exit 1
    fi
  fi
  if ! [[ $ARCHIVE_BATCHES =~ ^([1-9][0-9]?|100)$ ]]; then
    echo "ARCHIVE_BATCHES must be between 1 and 100" >&2
    exit 1
  fi
  if [[ ${ARCHIVE_TMPFS:-0} == 1 && $ARCHIVE_BATCHES -gt 32 ]]; then
    echo "Limit the disposable 2 GiB object store to 32 batches" >&2
    exit 1
  fi
  # The benchmark uses the capacity database and S3 service only. Keep the
  # TLS firmware origin and any developer-managed data outside this project.
  export APP_IMAGE=${APP_IMAGE:-iot-app:local}
  export CAPACITY_SHARED_BUFFERS=${CAPACITY_SHARED_BUFFERS:-2GB}
  export CAPACITY_MAX_WAL_SIZE=${CAPACITY_MAX_WAL_SIZE:-8GB}
  export CAPACITY_WAL_INIT_ZERO=${CAPACITY_WAL_INIT_ZERO:-off}
  export S3_AUTH=static S3_ALLOW_HTTP=true S3_ARCHIVE_BUCKET=iot-telemetry-archive
  S3_ACCESS_KEY=iot-$(openssl rand -hex 10)
  S3_SECRET_KEY=$(openssl rand -hex 32)
  POSTGRES_PASSWORD=$(openssl rand -hex 24)
  export S3_ACCESS_KEY S3_SECRET_KEY POSTGRES_PASSWORD
  unset S3_SESSION_TOKEN S3_FIRMWARE_BUCKET
  services=(archive-store)
  if [[ -z ${IOT_POSTGRES_TEST_DSN:-} ]]; then
    services+=(postgres)
  fi
  stack=(docker compose -p "iot-archive-test-$$" -f deploy/e2e/compose.yml -f deploy/e2e/capacity.yml -f "$dir/bench.yml")
  cat > "$dir/bench.yml" <<'EOF'
services:
  postgres:
    ports: ["127.0.0.1::5432"]
    environment:
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
  archive-store:
    ports: ["127.0.0.1::8333"]
    environment:
      AWS_ACCESS_KEY_ID: ${S3_ACCESS_KEY}
      AWS_SECRET_ACCESS_KEY: ${S3_SECRET_KEY}
EOF
  if [[ ${ARCHIVE_TMPFS:-0} == 1 ]]; then
    cat >> "$dir/bench.yml" <<'EOF'
    mem_limit: 2560m
    tmpfs: ["/data:size=2g"]
EOF
  else
    cat >> "$dir/bench.yml" <<'EOF'
    volumes: ["objects:/data"]
volumes:
  objects:
EOF
  fi
  started=1
  "${stack[@]}" up -d --wait --wait-timeout 120 "${services[@]}"
  origin=$("${stack[@]}" port archive-store 8333)
  export S3_ENDPOINT="http://$origin"
  if [[ -z ${IOT_POSTGRES_TEST_DSN:-} ]]; then
    address=$("${stack[@]}" port postgres 5432)
    export IOT_POSTGRES_TEST_DSN="postgres://iot:$POSTGRES_PASSWORD@$address/iot?sslmode=disable"
  fi
  source scripts/loadtest/sampling.sh
  collect_host_swap || echo "host_swap unavailable"
  rc=0
  IOT_TEST_LOCAL_S3=1 go test -count=1 -run '^$' -bench '^BenchmarkArchiveDuringWrites$' \
    -benchtime="${ARCHIVE_BATCHES}x" ./internal/pipeline || rc=$?
  collect_host_swap || echo "host_swap unavailable"
  exit "$rc"
fi

# Local firmware tests have their own loopback origin and TLS credentials.
root="$dir/monitoring/ota"
stack=(docker compose -p "iot-objects-test-$$" -f "$root/compose.yml")
mkdir -p "$root" "$dir/scripts" "$dir/internal/objectstore"
cp monitoring/ota/{compose.yml,download.conf.template} "$root/"
cp scripts/prepare-local-ota.sh "$dir/scripts/"
"$dir/scripts/prepare-local-ota.sh"
set -a
source "$root/local/s3.env"
set +a
# Let Docker reserve both loopback ports for this stack, including concurrent runs.
export LOCAL_S3_PORT=0 LOCAL_OTA_PORT=0
GOOS=linux CGO_ENABLED=0 go build -o "$root/local/ota-tool" ./cmd/ota-tool
started=1
"${stack[@]}" up -d --wait --wait-timeout 120

s3=$("${stack[@]}" port objects 8333)
https=$("${stack[@]}" port ota-download 8443)
export S3_ENDPOINT="http://$s3" OTA_UPLOAD_ORIGIN="https://$https" OTA_DOWNLOAD_ORIGIN="https://$https"

# TestLocalS3 reads the CA relative to the package directory.
go test -c -o "$dir/internal/objectstore/storage.test" ./internal/objectstore
(cd "$dir/internal/objectstore" && IOT_TEST_LOCAL_S3=1 ./storage.test -test.v=test2json -test.run '^TestLocalS3$') |
  go tool test2json -p iot/internal/objectstore > "$IOT_TEST_EVENTS/s3.jsonl"
if [[ -n ${TEST_ARCHIVE:-} ]]; then
  IOT_TEST_LOCAL_S3=1 go test -count=1 -json ./internal/pipeline -run "^(${TEST_ARCHIVE// /|})$" > "$IOT_TEST_EVENTS/archive.jsonl"
fi
if [[ -n ${TEST_FIRMWARE:-} ]]; then
  IOT_TEST_LARGE_OTA=1 go test -count=1 -json ./internal/console -run "^${TEST_FIRMWARE}$" > "$IOT_TEST_EVENTS/firmware.jsonl"
fi
