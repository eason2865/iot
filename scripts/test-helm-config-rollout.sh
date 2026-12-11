#!/usr/bin/env bash
set -euo pipefail

for service in device-worker telemetry-ingestor iot-core management-api; do
  checksum() {
    helm template iot charts/iot --show-only "templates/$service.yaml" \
      --set-string "tdengine.writeTimeout=$1" | awk '/checksum\/config:/ {print $2}'
  }
  before=$(checksum 10s)
  after=$(checksum 15s)
  [[ -n "$before" && -n "$after" && "$before" != "$after" ]] || {
    echo "$service did not roll on ConfigMap change" >&2
    exit 1
  }
done
