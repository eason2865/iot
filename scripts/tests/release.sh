#!/usr/bin/env bash
set -euo pipefail
dir=$(mktemp -d)
arch=$(go env GOHOSTARCH)
export APP_IMAGE="iot-release-test:$(basename "$dir" | tr '[:upper:]' '[:lower:]')-$$"
cleanup() {
  local rc=$?
  if docker image inspect "$APP_IMAGE" >/dev/null 2>&1; then
    docker image rm "$APP_IMAGE" || rc=1
  fi
  rm -rf "$dir"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Build a fresh image without overwriting iot-app:local or developer binaries.
make build GOOS=linux GOARCH="$arch" BIN_DIR="$dir/bin/linux/$arch"
# Use the Dockerfile's pinned CA bundle even when BuildKit cannot reach
# registry metadata. Docker reuses the local digest or pulls it once.
trust=$(awk '/^FROM .* AS trust$/ {print $3}' Dockerfile)
[[ $trust == *@sha256:* ]]
bundle=/etc/ssl/certs/ca-certificates.crt
mkdir -p "$dir/trust/etc/ssl/certs"
docker run --rm --network none --entrypoint /bin/cat "$trust" "$bundle" > "$dir/trust$bundle"
test -s "$dir/trust$bundle"
docker build --build-context "trust=$dir/trust" --platform "linux/$arch" -f Dockerfile -t "$APP_IMAGE" "$dir"
make verify-image APP_IMAGE="$APP_IMAGE" GOARCH="$arch"
scripts/test-release-e2e.sh
