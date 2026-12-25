#!/usr/bin/env bash
set -euo pipefail
check() {
  helm lint charts/iot "$@"
  helm template iot charts/iot "$@" >/dev/null
}
helm lint charts/iot --set alertAssistant.enabled=true,alertAssistant.alerts.enabled=true
check
check -f charts/iot/values-production.yaml
check -f charts/iot/values-production.yaml -f charts/iot/values-regional.yaml
bash scripts/test-helm-config-rollout.sh
