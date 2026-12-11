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

for values in charts/iot/values.yaml charts/iot/values-production.yaml; do
  worker=$(helm template iot charts/iot -f "$values" --show-only templates/device-worker.yaml \
    --set-string externalDependencies.wait.postgresHost=probe-postgres \
    --set-string externalDependencies.wait.emqxHost=probe-emqx)
  if [[ "$worker" != *"nc -z probe-postgres "* || "$worker" == *"probe-emqx"* ]]; then
    echo "device-worker must be able to scan offline alarms with only PostgreSQL available ($values)" >&2
    exit 1
  fi
done
