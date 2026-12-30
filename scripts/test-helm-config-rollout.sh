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

# Core discovery must return only ready Pods and keep the existing mTLS identity.
helm template iot charts/iot -f charts/iot/values-production.yaml --set deviceWorker.telemetryConcurrency=4 |
  ruby -ryaml -e '
    objects = YAML.load_stream(STDIN.read).compact.to_h { |d| [[d["kind"], d.dig("metadata", "name")], d] }
    svc = objects.fetch(["Service", "iot-core-grpc"]).fetch("spec")
    abort "Expected ready Core Pod addresses" unless svc["clusterIP"] == "None" && !svc["publishNotReadyAddresses"]
    core = objects.fetch(["Deployment", "iot-core"]).dig("spec", "template")
    server = core.dig("spec","containers",0)
    abort "Core probe mismatch" unless server.dig("readinessProbe","httpGet") == {"path"=>"/readyz","port"=>9101} &&
      server.dig("readinessProbe","timeoutSeconds") > 2 &&
      %w[startupProbe livenessProbe].all? { |p| server.dig(p,"tcpSocket","port") == 9001 }
    abort "Telemetry budget missing" unless objects.fetch(["ConfigMap","iot-common-config"]).dig("data","DEVICE_WORKER_TELEMETRY_CONCURRENCY") == "4"
    abort "Core selector mismatch" unless svc["selector"] == {"app" => "iot-core"} && core.dig("metadata","labels","app") == "iot-core"
    abort "Expected only Core gRPC" unless svc["ports"].map { |p| [p["port"],p["targetPort"]] } == [[9001,9001]]
    abort "Core ClusterIP must remain available" if objects.fetch(["Service", "iot-core"]).dig("spec","clusterIP") == "None"
    endpoint = objects.fetch(["ConfigMap", "iot-common-config"]).dig("data", "IOT_CORE_ENDPOINTS")
    abort "Gateway must resolve Pods" unless endpoint == "dns:///iot-core-grpc:9001"
    gateway = objects.fetch(["Deployment","management-api"]).dig("spec","template","spec")
    abort "Gateway waits for wrong address" unless gateway.dig("initContainers",0,"command").join(" ").include?("nc -z iot-core-grpc 9001")
    env = gateway.dig("containers",0,"env")
    abort "Unexpected Core certificate name" unless env.any? { |v| v["name"] == "IOT_CORE_TLS_SERVER_NAME" && v["value"] == "iot-core" }
  '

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

# Pool overrides must reach only the intended process, including maxIdle=0.
helm template iot charts/iot -f charts/iot/values-production.yaml \
  --set alertAssistant.enabled=true,alertAssistant.alerts.enabled=true \
  --set postgres.pools.device-worker.maxOpen=3,postgres.pools.device-worker.maxIdle=0,postgres.pools.device-worker.lifetime=15m |
  ruby -ryaml -e '
    deployments = YAML.load_stream(STDIN.read).compact.select { |doc| doc["kind"] == "Deployment" }
    limits = {"iot-core"=>10, "telemetry-ingestor"=>10, "device-worker"=>3, "management-api"=>12, "ops-agent"=>5}
    limits.each do |name, limit|
      pod = deployments.find { |doc| doc.dig("metadata", "name") == name }
      abort "Missing deployment #{name}" unless pod
      env = pod.dig("spec","template","spec","containers",0,"env").to_h { |e| [e["name"],e["value"]] }
      worker = name == "device-worker"
      abort "Unexpected pool budget for #{name}" unless env["POSTGRES_MAX_OPEN_CONNS"] == limit.to_s &&
        env["POSTGRES_MAX_IDLE_CONNS"] == (worker ? "0" : nil) &&
        env["POSTGRES_CONN_MAX_LIFETIME"] == (worker ? "15m" : "30m")
    end
  '

# Production stages an isolated archive job without starting eviction.
helm template iot charts/iot -f charts/iot/values-production.yaml \
  --set autoscaling.worker.keda=true,autoscaling.worker.prometheus=http://prometheus:9090 |
  ruby -ryaml -e '
    docs = YAML.load_stream(STDIN.read).compact
    scales = docs.select { |d| d.dig("spec", "scaleTargetRef", "name") == "device-worker" }
    abort "Worker scaling conflict" unless scales.map { |d| d["kind"] } == ["ScaledObject"]
    job = docs.find { |d| d["kind"] == "CronJob" && d.dig("metadata","name") == "telemetry-archive" }
    abort "Production must stage archiving" unless job && job.dig("spec", "suspend") == true
    abort "Archive secret not isolated" unless job.dig("spec","jobTemplate","spec","template","spec","containers",0,"envFrom",0,"secretRef","name") == "iot-archive"
  '

# DDL must keep running even when S3 is unavailable or disabled.
helm template iot charts/iot -f charts/iot/values-production.yaml --set archive.enabled=false |
  ruby -ryaml -e '
    jobs = YAML.load_stream(STDIN.read).compact.select { |d| d["kind"] == "CronJob" }
    abort "Missing independent partition job" unless jobs.size == 1 && jobs[0].dig("metadata","name") == "telemetry-partitions"
    pod = jobs[0].dig("spec","jobTemplate","spec","template","spec")
    c = pod.fetch("containers").first
    abort "DDL job must use only its own database secret" unless !jobs[0].dig("spec","suspend") &&
      c["command"] == ["/usr/local/bin/telemetry-partitions"] && !c.key?("envFrom") && c["env"].size == 1 &&
      c.dig("env",0,"valueFrom","secretKeyRef") == {"key"=>"POSTGRES_DSN","name"=>"iot-partitions"}
  '

# Firmware verification can run without issuing presigned upload URLs.
storage=(--set archive.enabled=true,archive.bucket=customer-archive
         --set ota.bucket=customer-firmware,ota.downloadOrigin=https://firmware.example,ota.signingKeys.t.p=test)
helm template iot charts/iot "${storage[@]}" |
  ruby -ryaml -e '
    docs = YAML.load_stream(STDIN.read).compact
    api = docs.find { |d| d["kind"] == "Deployment" && d.dig("metadata","name") == "management-api" }
    job = docs.find { |d| d["kind"] == "CronJob" && d.dig("metadata","name") == "telemetry-archive" }
    env = api.dig("spec","template","spec","containers",0,"env").to_h { |e| [e["name"],e["value"]] }
    archive = job.dig("spec","jobTemplate","spec","template","spec","containers",0,"env").to_h { |e| [e["name"],e["value"]] }
    abort "Expected verification only" unless env["OTA_UPLOAD_ORIGIN"] == "" && env["OTA_DOWNLOAD_ORIGIN"] == "https://firmware.example"
    abort "Wrong firmware bucket" unless env["S3_FIRMWARE_BUCKET"] == "customer-firmware"
    abort "Wrong archive bucket" unless archive["S3_ARCHIVE_BUCKET"] == "customer-archive"
  '
if helm template iot charts/iot "${storage[@]}" --set archive.bucket=customer-firmware >/dev/null 2>&1; then
  echo "Archive and firmware buckets must differ" >&2
  exit 1
fi

regional=(-f charts/iot/values-production.yaml -f charts/iot/values-regional.yaml)
helm lint charts/iot "${regional[@]}"
manifest=$(helm template iot charts/iot "${regional[@]}" --set console.podLogs=true,alertAssistant.enabled=true)
for setting in 'KAFKA_TLS: "true"' 'KAFKA_TOPIC_MODE: "external"' 'KAFKA_SASL_MECHANISM: "MSK_IAM"' \
  'serviceAccountName: "iot-gateway"' 'serviceAccountName: "iot-archive"' 'path: /console'; do
  grep -Fq "$setting" <<< "$manifest" || { echo "Missing regional setting: $setting" >&2; exit 1; }
done
if helm template iot charts/iot "${regional[@]}" --set kafka.tls=false >/dev/null 2>&1; then
  echo "Insecure Kafka SASL settings accepted" >&2
  exit 1
fi

ruby -ryaml -rjson -e '
  docs = YAML.load_stream(STDIN.read).compact
  ingress = docs.find { |d| d["kind"] == "Ingress" }
  spec = ingress.fetch("spec")
  annotations = ingress.dig("metadata", "annotations")
  attributes = annotations.fetch("alb.ingress.kubernetes.io/load-balancer-attributes").split(",").to_h { |pair| pair.strip.split("=", 2) }
  abort "ALB can cut off OTA registration" unless Integer(attributes.fetch("idle_timeout.timeout_seconds")) > 300
  paths = spec.fetch("rules").flat_map { |r| r.dig("http","paths") }
  abort "Expected private HTTPS ALB" unless spec["ingressClassName"] == "alb" &&
    annotations["alb.ingress.kubernetes.io/scheme"] == "internal" &&
    annotations["alb.ingress.kubernetes.io/target-type"] == "ip" &&
    annotations["alb.ingress.kubernetes.io/healthcheck-path"] == "/readyz" &&
    JSON.parse(annotations["alb.ingress.kubernetes.io/listen-ports"]) == [{"HTTPS"=>443}] &&
    spec["tls"] == [{"hosts"=>[spec.dig("rules",0,"host")]}] &&
    paths.map { |p| p["path"] } == ["/console"]
  job = docs.find { |d| d["kind"] == "CronJob" && d.dig("metadata","name") == "telemetry-archive" }
  container = job.dig("spec","jobTemplate","spec","template","spec","containers",0)
  abort "Regional archive must start suspended with AWS authentication" unless job.dig("spec","suspend") == true &&
    container["env"].include?({"name"=>"S3_AUTH", "value"=>"aws"})
' <<< "$manifest"

helm template iot charts/iot "${regional[@]}" --set archive.suspend=false,archive.rawDays=45,archive.receiptDays=120,archive.mibPerSecond=12 \
  --show-only templates/telemetry-archive.yaml | ruby -ryaml -e '
    spec = YAML.load(STDIN.read).fetch("spec")
    args = spec.dig("jobTemplate","spec","template","spec","containers",0,"args")
    abort "Wrong active retention policy" unless spec["suspend"] == false &&
      args.include?("-raw-days=45") && args.include?("-receipt-days=120") && args.include?("-mib-per-second=12")
  '

if helm template iot charts/iot "${regional[@]}" --set archive.mibPerSecond=-1 >/dev/null 2>&1; then
  echo 'Accepted a negative archive rate' >&2
  exit 1
fi

gateway=(--set gateway.enabled=true,gateway.name=edge,gateway.namespace=infra,gateway.sectionName=https,gateway.host=console.example.com)
helm template iot charts/iot -f charts/iot/values-production.yaml "${gateway[@]}" | ruby -ryaml -e '
  docs = YAML.load_stream(STDIN.read).compact
  abort "Unexpected ingress" if docs.any? { |d| d["kind"] == "Ingress" }
  route = docs.find { |d| d["kind"] == "HTTPRoute" }.fetch("spec")
  timeouts = route.dig("rules",0,"timeouts")
  abort "HTTPRoute can cut off OTA registration" unless timeouts == {"request"=>"310s","backendRequest"=>"310s"}
  abort "Wrong Gateway API target" unless route["parentRefs"] == [{"name"=>"edge","namespace"=>"infra","sectionName"=>"https"}] &&
    route["hostnames"] == ["console.example.com"] &&
    route.dig("rules",0,"matches",0,"path") == {"type"=>"PathPrefix","value"=>"/console"} &&
    route.dig("rules",0,"backendRefs") == [{"name"=>"management-api","port"=>8080}]
'
if helm template iot charts/iot "${regional[@]}" "${gateway[@]}" >/dev/null 2>&1; then
  echo "Two console entrypoints enabled" >&2
  exit 1
fi

# Tenant IDs are opaque MQTT topic parts. Never reinterpret a comma as a delimiter.
helm template iot charts/iot --show-only templates/configmap.yaml --set-json 'deviceWorker.tenantIDs=["west,plant",","]' |
  ruby -ryaml -rjson -e '
    value = YAML.load(STDIN.read).fetch("data").fetch("DEVICE_WORKER_TENANT_IDS")
    abort "Worker scope changed" unless JSON.parse(value) == ["west,plant", ","]
  '
for ids in '[]' '[""]' '["west",null]' '"west,plant"'; do
  if helm template iot charts/iot --set-json "deviceWorker.tenantIDs=$ids" >/dev/null 2>&1; then
    echo "invalid worker scope accepted: $ids" >&2
    exit 1
  fi
done
