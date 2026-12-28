#!/usr/bin/env bash
set -euo pipefail
# Use the same loopback-only firmware origin as make ota-local. Never reuse
# that project's volume, certificates or access keys.
dir=$(mktemp -d)
root="$dir/monitoring/ota"
stack=(docker compose -p "iot-objects-test-$$" -f "$root/compose.yml")
cleanup() {
  local rc=$?
  if [[ -f "$root/local/s3.env" ]]; then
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
  : "${IOT_POSTGRES_TEST_DSN:?set a disposable PostgreSQL test DSN}"
  if ! [[ $ARCHIVE_BATCHES =~ ^([1-9][0-9]?|100)$ ]]; then
    echo "ARCHIVE_BATCHES must be between 1 and 100" >&2
    exit 1
  fi
  if [[ ${ARCHIVE_TMPFS:-0} == 1 && $ARCHIVE_BATCHES -gt 32 ]]; then
    echo "Limit the disposable 2 GiB object store to 32 batches" >&2
    exit 1
  fi
fi

mkdir -p "$root" "$dir/scripts" "$dir/internal/objectstore"
cp monitoring/ota/{compose.yml,download.conf.template} "$root/"
cp scripts/prepare-local-ota.sh "$dir/scripts/"
"$dir/scripts/prepare-local-ota.sh"
set -a
source "$root/local/s3.env"
set +a
GOOS=linux CGO_ENABLED=0 go build -o "$root/local/ota-tool" ./cmd/ota-tool
if [[ ${1:-} == --benchmark-archive && ${ARCHIVE_TMPFS:-0} == 1 ]]; then
  # Disposable comparison only. Never redirect the local firmware store.
  cat > "$dir/tmpfs.yml" <<'EOF'
services:
  objects:
    volumes:
      - type: tmpfs
        target: /data
        tmpfs:
          size: 2147483648
EOF
  stack+=(-f "$dir/tmpfs.yml")
fi
"${stack[@]}" up -d --wait --wait-timeout 120

if [[ ${1:-} == --benchmark-archive ]]; then
  IOT_TEST_LOCAL_S3=1 go test -count=1 -run '^$' -bench '^BenchmarkArchiveDuringWrites$' \
    -benchtime="${ARCHIVE_BATCHES}x" ./internal/pipeline
  exit
fi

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
