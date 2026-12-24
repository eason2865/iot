#!/usr/bin/env sh
set -eu

PROJECT_ROOT="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
RELEASE="${RELEASE:-iot}"
NAMESPACE="${NAMESPACE:-iot}"
CHART="${CHART:-$PROJECT_ROOT/charts/iot}"
TIMEOUT="${TIMEOUT:-180s}"
CHECK_EXTERNAL_DEPS="${CHECK_EXTERNAL_DEPS:-1}"
APP_IMAGE="${APP_IMAGE:-$(make -sf "$PROJECT_ROOT/Makefile" image-name CHART="$CHART")}"
DEPLOY_APP_IMAGE="$APP_IMAGE"
gateway_override=${DOCKER_GATEWAY_HOST:-}
DOCKER_GATEWAY_HOST="${DOCKER_GATEWAY_HOST:-192.168.65.254}"
DOCKER_GATEWAY_KAFKA_PORT="${DOCKER_GATEWAY_KAFKA_PORT:-29092}"
EMQX_HOST="${EMQX_HOST:-emqx-listeners.emqx.svc.cluster.local}"
EMQX_PORT="${EMQX_PORT:-1883}"
MANAGEMENT_API_TOKEN="${IOT_MANAGEMENT_API_TOKEN:-local-development-token}"
MANAGEMENT_API_TOKENS="${IOT_MANAGEMENT_API_TOKENS:-}"
EMQX_INTERNAL_PASSWORD="${IOT_EMQX_INTERNAL_PASSWORD:-local-mqtt-service-password}"
IOT_CORE_MQTT_AUTH_TOKEN="${IOT_CORE_MQTT_AUTH_TOKEN:-local-mqtt-auth-token}"
POSTGRES_DSN="${IOT_POSTGRES_DSN:-postgres://iot:iot123@${DOCKER_GATEWAY_HOST}:5432/iot?sslmode=disable}"
TDENGINE_DSN="${IOT_TDENGINE_DSN:-root:taosdata@http(${DOCKER_GATEWAY_HOST}:6041)/iot}"
GRPC_TLS_ENABLED="${GRPC_TLS_ENABLED:-1}"
GRPC_TLS_SECRET="${GRPC_TLS_SECRET:-iot-grpc-tls}"
GRPC_TLS_DIR="${GRPC_TLS_DIR:-$PROJECT_ROOT/deploy/grpc-certs}"

endpoints=$(cd "$PROJECT_ROOT" && DOCKER_GATEWAY_HOST="$DOCKER_GATEWAY_HOST" POSTGRES_DSN="$POSTGRES_DSN" TDENGINE_DSN="$TDENGINE_DSN" go run ./scripts/local-dependency-endpoints)
read -r POSTGRES_HOST POSTGRES_PORT TDENGINE_HOST TDENGINE_PORT GATEWAY_IP <<EOF
$endpoints
EOF

wait_for_docker_deps() {
  kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  # Probe with the same host aliases as Core, including overrides from the values file.
  manifest=$(run_chart template "$RELEASE" "$CHART" --show-only templates/iot-core.yaml)
  aliases=$(printf '%s\n' "$manifest" | kubectl create --dry-run=client --validate=false -n "$NAMESPACE" \
    -f - -o 'jsonpath={.spec.template.spec.hostAliases}')
  kubectl run iot-docker-netcheck \
    --overrides="{\"spec\":{\"hostAliases\":${aliases:-[]}}}" \
    --rm \
    -i \
    --restart=Never \
    --image=busybox:1.38.0@sha256:850f8d5ddea5167d5818f023fbbf809d9dcffc9d3c844e597e26b27b401ab7d5 \
    -n "$NAMESPACE" \
    --env="DOCKER_GATEWAY_HOST=$DOCKER_GATEWAY_HOST" \
    --env="DOCKER_GATEWAY_KAFKA_PORT=$DOCKER_GATEWAY_KAFKA_PORT" \
    --env="POSTGRES_HOST=$POSTGRES_HOST" --env="POSTGRES_PORT=$POSTGRES_PORT" \
    --env="TDENGINE_HOST=$TDENGINE_HOST" --env="TDENGINE_PORT=$TDENGINE_PORT" \
    --env="EMQX_HOST=$EMQX_HOST" \
    --env="EMQX_PORT=$EMQX_PORT" \
    -- sh -c 'set -e
      nc -z "$POSTGRES_HOST" "$POSTGRES_PORT"
      nc -z "$DOCKER_GATEWAY_HOST" "$DOCKER_GATEWAY_KAFKA_PORT"
      nc -z "$EMQX_HOST" "$EMQX_PORT"
      nc -z "$TDENGINE_HOST" "$TDENGINE_PORT"
      echo external-deps-ok'
}

load_local_image() {
  cluster="$(kubectl config view --minify -o 'jsonpath={.contexts[0].context.cluster}')"
  case "$cluster" in
    docker-desktop)
      nodes="$(kubectl get nodes -o 'jsonpath={.items[*].metadata.name}')"
      [ -n "$nodes" ] || { echo "No Docker Desktop Kubernetes nodes found" >&2; return 1; }
      ;;
    kind-?*) command -v kind >/dev/null || { echo "kind CLI required for $cluster" >&2; return 1; } ;;
    *) echo "Unsupported local Kubernetes cluster: $cluster (context $KUBE_CONTEXT)" >&2; return 1 ;;
  esac

  image_id="$(docker image inspect --format '{{.Id}}' "$APP_IMAGE")"
  image_name="${APP_IMAGE%@*}"
  case "${image_name##*/}" in *:*) image_name="${image_name%:*}" ;; esac
  suffix="$(printf '%s' "${image_id#sha256:}" | cut -c1-12)"
  DEPLOY_APP_IMAGE="${image_name}:local-${suffix}"
  (
    current_id="$(docker image inspect --format '{{.Id}}' "$DEPLOY_APP_IMAGE" 2>/dev/null || true)"
    if [ -z "$current_id" ]; then
      docker tag "$APP_IMAGE" "$DEPLOY_APP_IMAGE"
      trap 'docker image rm "$DEPLOY_APP_IMAGE" >/dev/null' EXIT
    elif [ "$current_id" != "$image_id" ]; then
      echo "Local tag already refers to a different image: $DEPLOY_APP_IMAGE" >&2
      exit 1
    fi
    if [ "$cluster" = docker-desktop ]; then
      for node in $nodes; do
        docker save "$DEPLOY_APP_IMAGE" | docker exec -i "$node" ctr -n k8s.io images import -
      done
    else
      kind load docker-image "$DEPLOY_APP_IMAGE" --name "${cluster#kind-}"
    fi
  )
}

wait_for_deployment() {
  name="$1"
  if kubectl get deployment "$name" -n "$NAMESPACE" >/dev/null 2>&1; then
    kubectl rollout status "deployment/$name" -n "$NAMESPACE" --timeout="$TIMEOUT"
  fi
}

run_chart() {
  if [ -n "${IOT_VALUES_FILE:-}" ]; then
    set -- "$@" -f "$IOT_VALUES_FILE"
  fi
  if [ "$GRPC_TLS_ENABLED" = "1" ]; then
    set -- "$@" --set grpcTLS.enabled=true --set-string "grpcTLS.secretName=$GRPC_TLS_SECRET"
  fi
  if [ -n "$gateway_override" ]; then
    set -- "$@" --set-string "externalDependencies.hostGatewayIP=$GATEWAY_IP"
  fi
  helm "$@" -n "$NAMESPACE" \
    --set-string "images.app=$DEPLOY_APP_IMAGE" \
    --set-string "externalDependencies.kafkaBrokers=$DOCKER_GATEWAY_HOST:$DOCKER_GATEWAY_KAFKA_PORT" \
    --set-string "externalDependencies.emqxUrl=tcp://$EMQX_HOST:$EMQX_PORT" \
    --set-string "externalDependencies.wait.emqxHost=$EMQX_HOST" \
    --set "externalDependencies.wait.emqxPort=$EMQX_PORT" \
    --set-string "externalDependencies.wait.postgresHost=$POSTGRES_HOST" \
    --set "externalDependencies.wait.postgresPort=$POSTGRES_PORT"
}

case "${1:-}" in
  --template) run_chart template "$RELEASE" "$CHART"; exit ;;
  --with-emqx|'') ;;
  *) echo "Usage: $0 [--template|--with-emqx]" >&2; exit 2 ;;
esac

# Pin the context for every operation, including image distribution.
KUBE_CONTEXT="${IOT_KUBE_CONTEXT:-$(kubectl config current-context)}"
kubectl() { command kubectl --context "$KUBE_CONTEXT" "$@"; }

# Validate/encode before mutating the cluster; Python 3 is a local deployment prerequisite.
EMQX_AUTHN_HEADERS_JSON="$(IOT_AUTH_CALLBACK_TOKEN="$IOT_CORE_MQTT_AUTH_TOKEN" python3 "$(dirname "$0")/emqx-auth-headers.py")"

sync_emqx_secret() {
  # EMQX consumes the complete headers map from its own namespace.
  kubectl create namespace emqx --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl -n emqx create secret generic iot-runtime-secrets \
    --from-literal=IOT_CORE_MQTT_AUTH_TOKEN="$IOT_CORE_MQTT_AUTH_TOKEN" \
    --from-literal=EMQX_AUTHN_HEADERS_JSON="$EMQX_AUTHN_HEADERS_JSON" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
}

# Verify the selected cluster is local before changing cluster-wide resources.
load_local_image

if [ "${1:-}" = "--with-emqx" ]; then
  if [ "$EMQX_HOST" != emqx-listeners.emqx.svc.cluster.local ] || [ "$NAMESPACE" != iot ]; then
    echo "The bundled local broker requires the default EMQX host and iot namespace." >&2
    exit 2
  fi
  IOT_KUBE_CONTEXT="$KUBE_CONTEXT" "$PROJECT_ROOT/scripts/install-emqx-operator.sh"
  replicas=$(kubectl -n emqx get emqx emqx --ignore-not-found -o 'jsonpath={.spec.coreTemplate.spec.replicas}/{.spec.replicantTemplate.spec.replicas}')
  case "$replicas" in
    ''|1/|1/0) ;;
    *) echo "Refusing to replace an existing multi-node EMQX deployment with a local broker." >&2; exit 1 ;;
  esac
  sync_emqx_secret
  kubectl apply -f "$PROJECT_ROOT/deploy/emqx/cluster.local.yaml"
  kubectl -n emqx wait --for=condition=Ready emqx/emqx --timeout=10m
fi

if [ "$CHECK_EXTERNAL_DEPS" = "1" ]; then
  wait_for_docker_deps
fi
if [ "${1:-}" != "--with-emqx" ]; then
  sync_emqx_secret
fi

kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NAMESPACE" create secret generic iot-runtime-secrets \
  --from-literal=MANAGEMENT_API_TOKEN="$MANAGEMENT_API_TOKEN" \
  --from-literal=MANAGEMENT_COMMAND_READ_TOKENS="${IOT_MANAGEMENT_COMMAND_READ_TOKENS:-}" \
  --from-literal=MANAGEMENT_API_TOKENS="$MANAGEMENT_API_TOKENS" \
  --from-literal=EMQX_PASSWORD="$EMQX_INTERNAL_PASSWORD" \
  --from-literal=EMQX_INTERNAL_PASSWORD="$EMQX_INTERNAL_PASSWORD" \
  --from-literal=IOT_CORE_MQTT_AUTH_TOKEN="$IOT_CORE_MQTT_AUTH_TOKEN" \
  --from-literal=POSTGRES_DSN="$POSTGRES_DSN" \
  --from-literal=TDENGINE_READ_DSN="${IOT_TDENGINE_READ_DSN:-$TDENGINE_DSN}" \
  --from-literal=TDENGINE_DSN="$TDENGINE_DSN" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

if [ "$GRPC_TLS_ENABLED" = "1" ]; then
  sh "$PROJECT_ROOT/scripts/gen-grpc-certs.sh" "$GRPC_TLS_DIR"
  kubectl -n "$NAMESPACE" create secret generic "$GRPC_TLS_SECRET" \
    --from-file=ca.crt="$GRPC_TLS_DIR/ca.crt" \
    --from-file=server.crt="$GRPC_TLS_DIR/server.crt" \
    --from-file=server.key="$GRPC_TLS_DIR/server.key" \
    --from-file=client.crt="$GRPC_TLS_DIR/client.crt" \
    --from-file=client.key="$GRPC_TLS_DIR/client.key" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
fi

run_chart --kube-context "$KUBE_CONTEXT" upgrade --install "$RELEASE" "$CHART" --wait --timeout "$TIMEOUT" --create-namespace

kubectl rollout restart deployment/management-api deployment/iot-core deployment/telemetry-ingestor deployment/device-worker -n "$NAMESPACE"

wait_for_deployment management-api
wait_for_deployment iot-core
wait_for_deployment telemetry-ingestor
wait_for_deployment device-worker
if kubectl get deployment ops-agent -n "$NAMESPACE" >/dev/null 2>&1; then
  kubectl rollout restart deployment/ops-agent -n "$NAMESPACE"
  wait_for_deployment ops-agent
fi

kubectl get pods -n "$NAMESPACE"

cat <<EOF

Helm deployment is ready.

This script deploys application services only:
  - management-api
  - iot-core
  - telemetry-ingestor
  - device-worker
  - ops-agent when enabled in IOT_VALUES_FILE

Useful local forwards:
  scripts/port-forward-local-monitoring.py

Prometheus, Grafana, and demo remain external/local. If using the repo Docker Compose:
  docker compose -f monitoring/docker-compose.yml up -d
EOF
