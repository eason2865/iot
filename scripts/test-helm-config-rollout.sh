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

check_local_postgres() {
  local host=$1 port=$2 gateway_ip=$3 rendered
  rendered=$(scripts/helm-deploy-local.sh --template)
  [[ $(grep -Fc "until nc -z $host $port" <<< "$rendered") == 3 ]] || {
    echo "Expected all three local PostgreSQL waits to use $host:$port" >&2
    return 1
  }
  ruby -ryaml -e '
    deployments = YAML.load_stream(STDIN.read).compact.select { |doc| doc["kind"] == "Deployment" }
    expected = ARGV[0].empty? ? [] : [{"ip" => ARGV[0], "hostnames" => ["host.docker.internal"]}]
    %w[management-api iot-core telemetry-ingestor device-worker].each do |name|
      pod = deployments.find { |doc| doc.dig("metadata", "name") == name }
      abort "Missing deployment #{name}" unless pod
      aliases = pod.dig("spec", "template", "spec", "hostAliases") || []
      abort "#{name}: expected #{expected.inspect}, got #{aliases.inspect}" unless aliases == expected
    end
  ' "$gateway_ip" <<< "$rendered"
}
DOCKER_GATEWAY_HOST= IOT_VALUES_FILE= IOT_POSTGRES_DSN= check_local_postgres 192.168.65.254 5432 192.168.65.254
DOCKER_GATEWAY_HOST=10.20.30.40 IOT_POSTGRES_DSN=postgres://host.docker.internal:5544/iot check_local_postgres host.docker.internal 5544 10.20.30.40
DOCKER_GATEWAY_HOST=gateway.test IOT_POSTGRES_DSN= check_local_postgres gateway.test 5432 ""
DOCKER_GATEWAY_HOST=gateway.test IOT_POSTGRES_DSN=postgres://db.test:5544/iot check_local_postgres db.test 5544 ""
DOCKER_GATEWAY_HOST= IOT_VALUES_FILE=charts/iot/values-production.yaml IOT_POSTGRES_DSN=postgres://db.test:5544/iot check_local_postgres db.test 5544 ""
