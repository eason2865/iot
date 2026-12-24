#!/usr/bin/env sh
# Pin both the target cluster and the cluster-wide operator manifest.
set -eu
context=${IOT_KUBE_CONTEXT:-$(kubectl config current-context)}
: "${context:?No Kubernetes context selected}"
kubectl() { command kubectl --context "$context" "$@"; }
version=3.0.0
digest=eaee9beea7fa8366cb342eba7b1552683283cf22119d22d8b5088a50b83bcc5f
controller=emqx-operator-controller-manager
namespace=emqx-operator-system
crd=emqxes.apps.emqx.io

# Replacing a CRD does not convert objects persisted under an earlier schema.
stored=$(kubectl get crd "$crd" --ignore-not-found -o 'jsonpath={.status.storedVersions[*]}')
case "$stored" in
  ''|v3beta1) ;;
  *) echo "EMQX on $context still stores $stored. Use a clean cluster or migrate existing resources before installing v3beta1." >&2; exit 1 ;;
esac
image=$(kubectl -n "$namespace" get deployment "$controller" --ignore-not-found \
  -o 'jsonpath={.spec.template.spec.containers[?(@.name=="manager")].image}')
if [ -n "$image" ] && [ "$image" != "ghcr.io/emqx/emqx-operator:$version" ]; then
  echo "Existing EMQX controller on $context uses $image. Reconcile the operator version before deploying." >&2
  exit 1
fi

if [ -z "$stored" ] || [ -z "$image" ]; then
  manifest=$(mktemp)
  trap 'rm -f "$manifest"' EXIT
  curl -fsSL --retry 2 --max-time 90 -o "$manifest" \
    "https://github.com/emqx/emqx-operator/releases/download/$version/install.yaml"
  python3 - "$manifest" "$digest" <<'PY'
import hashlib, pathlib, sys
if hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest() != sys.argv[2]:
    sys.exit("EMQX Operator manifest checksum mismatch")
PY
  kubectl apply --server-side -f "$manifest"
fi
kubectl wait --for=condition=Established "crd/$crd" --timeout=2m
kubectl -n "$namespace" rollout status "deployment/$controller" --timeout=3m
kubectl -n "$namespace" wait --for=condition=Available "deployment/$controller" --timeout=2m
