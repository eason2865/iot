# IoT Platform

English | [简体中文](README.zh-CN.md)

IoT Platform is an open-source, multi-tenant platform for connecting devices, ingesting telemetry, querying device state, and delivering commands. Devices connect to EMQX over MQTT. Kafka carries telemetry and commands asynchronously, PostgreSQL stores device and command state, and TDengine stores time-series data. The management API and console provide device administration, monitoring, and diagnostics.

<p align="center">
  <img alt="Go version" src="https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white" />
  <img alt="License" src="https://img.shields.io/badge/License-Apache_2.0-blue.svg" />
</p>

The **energy workspace** includes energy-storage and virtual power plant models, native MQTT and read-only Modbus TCP edge collection, bulk device onboarding, measurement history, device shadows and business alarms. [Energy workspace guide](docs/console.md#能源工作台)

## Architecture at a Glance

![IoT platform architecture showing device ingress, command acknowledgements, tenant management, and operations](docs/images/architecture.svg)

- **Telemetry ingress.** Devices publish through EMQX. The ingestor validates telemetry and attempts to record it in the PostgreSQL inbox before publishing to Kafka. The worker consumes telemetry, writes to TDengine and retries unfinished writes from the inbox.
- **Commands and acknowledgements.** The gateway calls iot-core over gRPC. Core claims dispatch leases in PostgreSQL and publishes to Kafka. The worker delivers commands through EMQX and persists device acknowledgements. Core marks commands that pass the acknowledgement deadline as timed out.
- **Tenant console.** The browser accesses `/console/` on management-api. Tenant grants govern device and command access. Managed access can store personnel and audit events in a dedicated PostgreSQL database.
- **Operations and alert analysis.** The optional ops-agent looks up command state through management-api and queries Prometheus and Tempo for evidence. Grafana can send alerts to the agent’s dedicated queue. Operators can review reports and ask follow-up questions in the AI Alert Assistant, with optional supplemental notifications to DingTalk.

[View the command delivery, acknowledgement, and diagnostics sequence](docs/images/command-cycle.svg)

## Features

- Device connectivity path: MQTT -> EMQX -> Go `telemetry-ingestor`
- Service split: `management-api` as the REST gateway, `iot-core` for core business
- Service calls: `management-api` reaches the core via the `iot-core:9001` Service DNS inside Kubernetes
- Async decoupling: telemetry, commands, and events all flow through Kafka
- Dual storage: TDengine for time-series data, PostgreSQL for business metadata and current state
- Command loop: create, dispatch, ACK, state-machine updates
- Reliable command delivery: database lease claiming, publish confirmation, timeout sweeping, UUIDv7 command IDs, ACK event auditing
- Failed messages land in `iot.dlq` and can be reviewed and replayed in batches via `dlq-replay`; every dead-letter attempt is counted in `iot_dlq_publish_total` by stage, the backlog is bounded by `KAFKA_DLQ_RETENTION_MS`, and two Grafana rules alert on dead letters and on dead-letter write failures
- EMQX authenticates device bcrypt secrets via an `iot-core` HTTP callback and issues tenant-scoped MQTT ACLs
- The management API requires a Bearer Token on all endpoints except health checks and contract endpoints
- TDengine uses per-device subtables with tenant/device tags; full long payloads live in PostgreSQL JSONB, while the time-series store keeps only hashes and index fields
- Multi-tenant isolation: `tenantId` flows through topics, messages, storage, and queries
- Standard contracts: MQTT JSON Schema, gRPC proto, and database migration scripts
- Locally runnable: connects to local Docker PostgreSQL / Kafka / EMQX / TDengine by default

## Current Implementation

- 8 runtime entrypoints: `cmd/ops-agent`, `cmd/management-api`, `cmd/iot-core`, `cmd/demo`, `cmd/telemetry-ingestor`, `cmd/device-worker`, `cmd/dlq-replay`, `cmd/migrate`, plus 2 E2E test tools (`cmd/e2eclient`, `cmd/e2espoof`)
- `management-api` uses go-zero REST; `iot-core` uses gRPC + protobuf
- Local Docker orchestration no longer includes a business service-discovery component
- PostgreSQL schema and upgrades: `migrations/`
- 1 MQTT message schema: `docs/mqtt-envelope.schema.json`
- Basic tests included; `go test ./...` runs directly

## Quick Start

### 1. Start dependencies

This project targets a local Docker environment by default. You need:

- PostgreSQL
- Kafka
- EMQX
- TDengine

### 2. Configure environment variables

Start from the example file:

```bash
cp .env.example .env
set -a
. ./.env
set +a
```

Default connection settings:

```bash
export POSTGRES_DSN=postgres://iot:iot123@localhost:5432/iot?sslmode=disable
export KAFKA_BROKERS=localhost:9092
export EMQX_URL=tcp://127.0.0.1:1883
export TDENGINE_DSN=root:taosdata@http(127.0.0.1:6041)/iot
export IOT_CORE_ENDPOINTS=127.0.0.1:9001
export IOT_CORE_LISTEN_ON=:9001
```

Optional topic and client-identity settings:

```bash
export KAFKA_TELEMETRY_TOPIC=iot.telemetry
export KAFKA_COMMAND_TOPIC=iot.command
export EMQX_TOPIC_FILTER=tenant/+/device/+/telemetry
export EMQX_TELEMETRY_INGESTOR_CLIENT_ID=iot-telemetry-ingestor
export EMQX_DEVICE_WORKER_CLIENT_ID=iot-device-worker
export DEVICE_WORKER_TENANT_IDS=   # optional CSV allowlist; empty = all tenants
export TDENGINE_TABLE=telemetry_v2
export TDENGINE_WRITE_TIMEOUT=5s
export KAFKA_DLQ_TOPIC=iot.dlq
export KAFKA_TOPIC_REPLICATION_FACTOR=1     # production: >= 3
export KAFKA_TOPIC_MIN_INSYNC_REPLICAS=1    # production: >= 2, else acks=all == acks=1
export KAFKA_DLQ_RETENTION_MS=604800000     # how long a dead letter stays replayable
export MANAGEMENT_API_TOKEN=change-me
export EMQX_INTERNAL_PASSWORD=change-me
```

The listen address defaults to `:8080` and can be overridden:

```bash
export PORT=8081
# or
export LISTEN_ADDR=:8081
```

### 3. Start the services

```bash
go run ./cmd/iot-core
go run ./cmd/management-api
go run ./cmd/demo
go run ./cmd/telemetry-ingestor
go run ./cmd/device-worker
```

Common development commands:

```bash
make fmt-check
make test
make build
```

## API

Health check and contract files:

- `GET /healthz`
- `GET /schemas/mqtt-envelope.json`

All management API requests except the health-check and contract endpoints above must carry `Authorization: Bearer <MANAGEMENT_API_TOKEN>`.

Core business endpoints:

- `POST /api/v1/tenants`
- `GET /api/v1/tenants`
- `POST /api/v1/tenants/{tenantId}/devices`
- `GET /api/v1/tenants/{tenantId}/devices`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}/status`
- `POST /api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry`
- `POST /api/v1/tenants/{tenantId}/devices/{deviceId}/commands`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}/commands`
- `GET /api/v1/tenants/{tenantId}/commands`
- `GET /api/v1/tenants/{tenantId}/commands/{commandId}`
- `POST /api/v1/tenants/{tenantId}/devices/{deviceId}/commands/{commandId}/acknowledgements`

The management API uses tenant-nested resources. Tenant identity comes exclusively from the path; existing device identity also belongs in the path. A new device supplies its `deviceId` in the creation body. Tenant-bound tokens can list their own devices.

Lists accept `pageSize` (default 50, explicit 1–100) and opaque `cursor`, returning `{ "items": [], "nextCursor": "" }`. Telemetry supports `startTime/endTime/type/sort`; commands support `deviceId/status/startTime/endTime/sort`. Times are offset-bearing RFC3339 with at most millisecond precision, using half-open intervals. Telemetry uses device event time; commands use creation time; default order is descending. Unknown, repeated, empty or malformed query parameters return 400. Keep cursor filter scope unchanged.

Acknowledgements carry `{ "status": "failed", "errorCode": "MOTOR_BLOCKED", "payload": {"reason":"jammed"} }`. Status is `acked` or `failed`; command responses expose the persisted `result`. Identical results are idempotent; conflicting results return 409. MQTT ACKs also require status, and DLQ replay retains results.

See the [API contract](docs/api-contract.md) for all fields, limits, boundaries and deployment instructions. Management REST routes are owned by `internal/adminapi`, without a separate OpenAPI document.

## Observability

- The four business services and demo expose `/metrics`
- `management-api` uses access logs with an explicit field allowlist (method, route template, status, duration and request ID). Request/response bodies, headers, query strings and arbitrary panic values are excluded. Core RPC statistics also exclude request content.
- Each business service starts an OpenTelemetry trace agent. Default file traces use `/tmp/<service>-traces.log`, an 8 MiB active file and at most two 8 MiB backups (`.1`/`.2`), for at most 24 MiB per service. Existing oversized files at these paths are discarded when this retention policy starts. Rotation failures or individual records above the limit fail export instead of growing the file. Helm retains the writable 128Mi temporary volume; traces are lost when the Pod is replaced. Use an external OTLP exporter for retained traces. Root sampling defaults to 0.1; valid parent sampling decisions are preserved. `/healthz`, `/readyz` and `/metrics` are excluded, including the readiness RPC into core.
- HTTP requests automatically get an `X-Request-Id`, propagated through the `management-api -> iot-core` gRPC call
- `demo` requests to `management-api` carry a request id and trace context, making load-test/integration chains easy to follow
- stdout logs are structured JSON, easy to search in containers and locally
- Tracing can be tuned via environment variables:
  - `OTEL_DISABLED=true`
  - `OTEL_BATCHER=file|jaeger|zipkin|otlpgrpc|otlphttp`
  - `OTEL_ENDPOINT=/tmp/iot-traces.log`
  - `OTEL_SAMPLER=0.1` (default; use `1.0` for full root sampling, range 0–1)

Sampled command traces carry the span attribute `iot.command.id`. The creation transaction persists a W3C `traceparent`, dispatch resumes it, and the worker extracts the parent from Kafka headers. Devices return the existing `commandId`. An ACK or timeout handler on any replica can recover the creation context from PostgreSQL. Command and ACK payloads stay out of span attributes.

On `command.dispatch`, `iot.command.age_at_dispatch_ms` measures age since creation, including earlier attempts. On `command.kafka.consume`, `iot.command.kafka_age_ms` measures age since the Kafka message timestamp. `command.mqtt.publish` measures the wait for the broker acknowledgement. Once the sent transition is recorded, `command.ack` or `command.timeout` reports `iot.command.ack_wait_ms`. An ACK racing ahead of the sent transition records the ACK alone. Recovery emits `command.requeued` or `command.failed`.

The Helm values `tracing.batcher`, `tracing.endpoint`, `tracing.sampler` and `tracing.httpSecure` apply to the four business deployments. To export to an existing OTLP/HTTP receiver set the batcher to `otlphttp`, the endpoint to `host:port` and `httpSecure=true` for HTTPS. Roll the pods after changing the configuration. The defaults use local files and 10% root sampling. Set the sampler to 1 for a focused test. For installations using a migration role, run the current `cmd/migrate` before rolling out the applications.

## Operations agent

Grafana can send alert events to the agent for automatic analysis. On firing or recovery, the agent queries service metrics and error traces and sends a separate DingTalk supplement. Grafana sends the original notification directly. [Setup and verification](docs/production-deployment.md#automatic-grafana-alert-analysis)

The `ops-agent` can run as a separate deployment. An operator supplies a tenant, command ID and optional question. The agent reads persisted command state from management-api, checks worker scrape health in Prometheus at the last status update, and searches Tempo for that command’s stages and timings. Verified findings, source availability and optional model advice are separate response fields.

```bash
kubectl -n iot port-forward svc/ops-agent 18085:8084
# In another terminal, use the operator token for this tenant.
curl -fsS -X POST "http://localhost:18085/api/v1/tenants/$TENANT_ID/commands/$COMMAND_ID/diagnoses" \
  -H "Authorization: Bearer $OPS_OPERATOR_TOKEN" -H 'Content-Type: application/json' \
  -d '{"question":"Which stages completed before timeout?"}'
```

The Helm setting `opsAgent.enabled` defaults to false. The [deployment guide](docs/production-deployment.md#operations-agent-30) covers credentials, external tools and model configuration. The local deployment script accepts `IOT_VALUES_FILE`. Start a local Tempo with `docker compose -f monitoring/docker-compose.yml --profile tracing up -d tempo`. It binds port 3200 for queries and 4317 for OTLP/gRPC on loopback by default. [API contract](docs/api-contract.md#ops-agent-30)

## Demo Simulator

`cmd/demo` is a standalone simulator that automatically:

- Creates a multi-tenant, multi-device topology from configuration
- Publishes random telemetry to MQTT
- Creates random command requests against `management-api`
- Subscribes to each tenant's command topic and replies with ACKs

Common environment variables:

```bash
export DEMO_MANAGEMENT_API_URL=http://127.0.0.1:8080
export DEMO_MQTT_URL=tcp://127.0.0.1:1883
export DEMO_TENANT_COUNT=5
export DEMO_DEVICES_PER_TENANT=10
export DEMO_TENANT_PREFIX=demo
export DEMO_PRODUCT_ID=product-demo
export DEMO_TICK_INTERVAL=250ms
export DEMO_TELEMETRY_BURST_MIN=1
export DEMO_TELEMETRY_BURST_MAX=5
export DEMO_COMMAND_BURST_MIN=1
export DEMO_COMMAND_BURST_MAX=3
```

It also exposes `GET /healthz` for K8s readiness/liveness probes.

## Topic Conventions

Use the following prefix consistently:

```text
tenant/{tenantId}/device/{deviceId}/...
```

Common topics:

- Uplink telemetry: `tenant/{tenantId}/device/{deviceId}/telemetry`
- Downlink command: `tenant/{tenantId}/device/{deviceId}/command`
- ACK receipt: `tenant/{tenantId}/device/{deviceId}/ack`

## Message Model

The platform uses a JSON envelope by default, which simplifies device integration, log troubleshooting, and protocol evolution.

`msgId`, `tenantId`, `deviceId` and `type` accept 1–64 UTF-8 bytes; `version` accepts 1–32 bytes. Control characters are rejected. Tenant/device identifiers also reject leading or trailing whitespace, `/`, `#` and `+`; topic builders preserve identifiers exactly. Tenant IDs additionally reject `:` because MQTT usernames are encoded as `tenantId:deviceId`; colons remain valid in device IDs. Existing tenants containing colons require an explicit identity migration, rather than automatic renaming. REST rejects invalid inputs with HTTP 400, while MQTT ingestion records them in the DLQ. Historical invalid fields remain pending in PostgreSQL and do not block compensation of valid telemetry. JSON Schema `maxLength` counts characters, so the server additionally enforces byte limits.

Required fields:

- `msgId`
- `tenantId`
- `deviceId`
- `ts`
- `type`
- `version`
- `payload`

Recommended fields:

- `traceId`
- `productId`
- `region`
- `seq`
- `schemaVersion`

Example:

```json
{
  "msgId": "b7a0d8c8-4f8b-4b1e-9d7d-3ad4d7fe1d2a",
  "tenantId": "t1",
  "deviceId": "d1",
  "ts": 1717670000000,
  "type": "telemetry",
  "version": "v1",
  "traceId": "trace-001",
  "payload": {
    "temp": 23.4,
    "humi": 60.1
  }
}
```

See [docs/mqtt-envelope.schema.json](docs/mqtt-envelope.schema.json) for the full schema.

## Project Structure

```text
iot/
├── cmd/
│   ├── ops-agent/           # Tenant-scoped command diagnosis
│   ├── management-api/      # Query and management API
│   ├── iot-core/            # Core business gRPC service
│   ├── demo/                # Simulator generating random traffic and ACKs
│   ├── telemetry-ingestor/  # MQTT ingestion and event decoupling
│   ├── device-worker/       # Kafka consumption, persistence, and downlink handling
│   ├── migrate/             # Database schema initialization
│   ├── dlq-replay/          # DLQ inspection and replay tool
│   └── e2eclient/ e2espoof/ # End-to-end test clients (not deployed)
├── internal/
│   ├── opsagent/   # Diagnosis tools and model adapter
│   ├── adminapi/   # REST gateway translating HTTP to iot-core calls
│   ├── bootstrap/  # Startup assembly
│   ├── contracts/  # Topic, envelope, state machine, REST response, and schema contracts
│   ├── core/       # Core business gRPC service implementation
│   ├── demo/       # Traffic simulator runtime
│   └── platform/   # Repositories, messaging, metrics, device-worker, MQTT/TDengine adapters, test REST harness
├── charts/iot/     # Helm deployment manifests
├── migrations/     # Database migrations
├── proto/          # iot-core protobuf contracts
├── monitoring/     # Local Prometheus, Grafana and optional Tempo configuration
└── docs/           # MQTT schema (single source, embedded via docs/contracts.go), deployment guide, and ADRs
```

## Documentation

Docs are layered by purpose to avoid maintaining duplicate architecture descriptions:

- [Production Deployment Guide](docs/production-deployment.md): production topology, deployment boundaries, long connections, scaling, and disaster-recovery baseline
- [EMQX long-connection cluster manifests](deploy/emqx/README.md): EMQX Operator, local single-node and production multi-node configurations
- [MQTT Envelope Schema](docs/mqtt-envelope.schema.json): machine contract for MQTT messages
- [Architecture Decision Records](docs/adr/): key architecture decisions, without duplicating full design docs
- [Initial migration](migrations/001_init.sql): PostgreSQL initial schema
- [Console guide](docs/console.md) for personnel permissions, screenshots, and scenario diagrams

## Local Helm + Docker Deployment

The recommended local setup is:

- Docker: PostgreSQL / Kafka / TDengine / Prometheus / Grafana / demo, plus forwarders that reach Kubernetes services
- Kubernetes: `management-api` / `iot-core` / `telemetry-ingestor` / `device-worker`, optional `ops-agent`, plus an EMQX cluster in a separate `emqx` namespace

Prometheus and Grafana are the observability layer for the whole IoT pipeline, but locally they deliberately run as standalone Docker Compose services rather than as part of the business Helm release. Prometheus discovers every Pod in the `iot` namespace via the Kubernetes API (`kubernetes_sd`, role `pod`) and scrapes each replica's `metrics` port through the apiserver pod proxy, so multi-replica services have no single-Pod blind spot; monitoring configuration and history survive business redeployments.

Both local and production manage the EMQX cluster via the EMQX Operator in a dedicated `emqx` namespace. Production uses the licensed multi-node manifest [`deploy/emqx/cluster.yaml`](deploy/emqx/cluster.yaml); local uses the single-node manifest [`deploy/emqx/cluster.local.yaml`](deploy/emqx/cluster.local.yaml), which runs under the community license. Local Compose only port-forwards MQTT `1883` and Dashboard `18083` to that cluster; in production, MQTT should be exposed via an L4 load balancer with TLS, and the Dashboard should stay on the private network.

All local IoT dependencies in Docker Desktop are grouped under the Compose project `iot`. Native services keep their original names: `postgres`, `kafka`, `tdengine`, `prometheus`, `grafana`; project-custom containers use the `iot-` prefix, e.g. `iot-demo`, `iot-k8s-forward-management-api`, and `iot-k8s-forward-emqx-listeners`. EMQX runs in the Kubernetes `emqx` namespace.

First make sure the local Docker dependencies are running, and that Kafka advertises listeners reachable from both host-side tests and k8s Pods:

```bash
docker rm -f kafka 2>/dev/null || true
docker run -d --name kafka \
  -p 9092:9092 \
  -p 29092:29092 \
  -e KAFKA_CFG_NODE_ID=1 \
  -e KAFKA_CFG_PROCESS_ROLES=broker,controller \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CFG_LISTENERS=HOST://:9092,DOCKER://:29092,CONTROLLER://:9093 \
  -e KAFKA_CFG_ADVERTISED_LISTENERS=HOST://localhost:9092,DOCKER://192.168.65.254:29092 \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,HOST:PLAINTEXT,DOCKER:PLAINTEXT \
  -e KAFKA_CFG_INTER_BROKER_LISTENER_NAME=HOST \
  -e KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=true \
  -e KAFKA_CFG_DELETE_TOPIC_ENABLE=true \
  -e ALLOW_PLAINTEXT_LISTENER=yes \
  bitnamilegacy/kafka:latest

docker inspect kafka --format '{{range .Config.Env}}{{println .}}{{end}}' | grep KAFKA_CFG_ADVERTISED_LISTENERS
# Expected: KAFKA_CFG_ADVERTISED_LISTENERS=HOST://localhost:9092,DOCKER://192.168.65.254:29092
```

Host-side Go E2E tests use `localhost:9092`; k8s Pods reach Docker Kafka via `192.168.65.254:29092`. If Kafka advertises only a single listener, clients receive broker metadata pointing to an address unreachable from the other side, surfacing as Kafka produce/consume timeouts in `iot-core` / `telemetry-ingestor` / `device-worker`. Docker Desktop uses `192.168.65.254` by default as the gateway for k8s Pods to reach Docker dependencies.

Start local EMQX first, then install the business services:

```bash
kubectl apply -f deploy/emqx/cluster.local.yaml
kubectl wait --for=condition=Ready emqx/emqx -n emqx --timeout=10m
helm upgrade --install iot charts/iot -n iot --create-namespace --wait --timeout 180s
kubectl rollout status deploy/iot-core -n iot
kubectl rollout status deploy/management-api -n iot
kubectl rollout status deploy/telemetry-ingestor -n iot
kubectl rollout status deploy/device-worker -n iot
```

Or use the repo script to run dependency connectivity checks, the Helm install, and rollout verification in one shot:

```bash
scripts/helm-deploy-local.sh
```

The script enforces an apps-only deployment: by default it installs `management-api`, `iot-core`, `telemetry-ingestor`, `device-worker`, and their shared configuration — not PostgreSQL, Kafka, EMQX, TDengine, Prometheus, Grafana, or demo. Create the local EMQX first as described above.
`iot-core` is the gRPC core dependency of `management-api`; the script waits for all four services to become ready.
On Docker Desktop Kubernetes, the script generates a temporary immutable `iot-app:local-<image-id>` tag from the image ID, imports it into the `desktop-control-plane` containerd, and passes it to Helm — preventing a rebuilt fixed tag from being shadowed by a stale image under k8s `IfNotPresent`. The temporary tag is removed after the import; locally you only need to keep `iot-app:3.21`.

The Helm chart defines the four business services and an optional ops-agent. PostgreSQL, Kafka, and TDengine are reached through the Docker Desktop gateway IP, while EMQX is reached via Kubernetes Service DNS. Containers accessing host ports still use `host.docker.internal`, e.g. Prometheus reaching the Kubernetes apiserver at `https://host.docker.internal:6443` for per-Pod metric scraping.

Create the channels for local Prometheus and demo to reach the k8s business services:

```bash
scripts/port-forward-local-monitoring.sh
```

Start all local Docker dependencies, monitoring, and demo:

```bash
docker compose -f monitoring/docker-compose.yml up -d
```

Verify:

```bash
curl http://127.0.0.1:18080/healthz
curl http://127.0.0.1:18084/healthz
curl 'http://127.0.0.1:9090/api/v1/targets?state=active'
docker exec iot-grafana wget -qO- 'http://prometheus:9090/api/v1/query?query=up'
```

## Local Monitoring

Both Prometheus and Grafana run locally in Docker. Prometheus uses `kubernetes_sd` (role `pod`) with a dedicated ServiceAccount token to scrape every running Pod in the `iot` namespace that exposes a container port named `metrics`, via the apiserver pod proxy (`/api/v1/namespaces/<ns>/pods/<pod>:<port>/proxy/metrics`) — each replica of each service is scraped individually. The Grafana data source is preconfigured to the Compose-internal address `http://prometheus:9090`.
Local monitoring now covers `management-api / iot-core / telemetry-ingestor / device-worker / demo`, with `iot-core` on its dedicated gRPC metrics port `9101`.

```bash
helm upgrade --install iot charts/iot -n iot --create-namespace
scripts/port-forward-local-monitoring.sh
docker compose -f monitoring/docker-compose.yml up -d
```

Grafana default account:

- URL: http://localhost:3000
- Fixed IoT folder URL: http://localhost:3000/dashboards/f/efobmswzeefi8d/
- Grafana data lives in the named Docker volume `iot-grafana-data`; the container uses the `unless-stopped` restart policy. Recreating the container preserves login settings and the database — do not delete this volume.
- User: `admin`
- Password: `admin`
- Available dashboards: `IoT Overview`, `IoT Management API`, `IoT Pipeline`, `IoT Core`

Pre-provisioned dashboards:

- [IoT Overview](http://localhost:3000/d/iot-overview/iot-overview)
- [IoT Management API](http://localhost:3000/d/iot-management-api/iot-management-api)
- [IoT Pipeline](http://localhost:3000/d/iot-pipeline/iot-pipeline)

### Management API Alerting Visualization

The top of `IoT Management API` shows related alerts with instance labels; the HTTP request panel highlights the 5xx series in red and marks the firing/resolution times of the linked rule. The marks correspond to alert evaluation state changes, not the exact time of any single request.

The dashboard top provides a rule entrypoint with a fixed UID; the Alert list's built-in data source is named `-- Grafana --`, which differs from the rule-source identifier `grafana` used in the API.

The rule template is `monitoring/grafana/alerts/management-api-http-5xx.json`: it computes the 5-minute average HTTP 5xx QPS by `route/status` and fires when `> 0` for 1 minute. It falls back to 0 when no 5xx series exists; the rule does not detect service outages. The 5-minute window also means the alert does not resolve immediately after the last error.

The template is imported via the Grafana API rather than read-only file provisioning, so thresholds, pause state, and notification channels remain editable in the UI after import. On a fresh environment, first create a contact point named "钉钉" (DingTalk) (or modify the receiver in the template); webhook credentials live only in Grafana and never enter the repo. First-time import example:

```bash
curl --fail-with-body -u "admin:${GRAFANA_ADMIN_PASSWORD}" \
  -H 'Content-Type: application/json' -H 'X-Disable-Provenance: true' \
  --data-binary @monitoring/grafana/alerts/management-api-http-5xx.json \
  http://localhost:3000/api/v1/provisioning/alert-rules
```

To update an existing rule, use `PUT /api/v1/provisioning/alert-rules/iot-management-api-http-5xx` instead. The template never overwrites edits made in the Grafana UI. A paused rule produces no new firing marks; historical marks are recorded only from the moment the panel association is created — earlier events are not backfilled.

There is also `monitoring/grafana/alerts/management-api-healthz-qps.json`: it only watches the `/healthz`, `2xx` series, using the same 5-minute average QPS, and fires on the next evaluation when strictly `> 1 req/s` (`for: 0s`, notification `group_wait: 0s`). The local `Management API HTTP` group evaluates every 60 seconds; notifications use the existing "钉钉" (DingTalk) contact point. The panel shows an orange dashed threshold, the rule links to the same HTTP panel, and it does not change the 5xx rule. For first-time import reuse the POST command above with the new filename; for updates use UID `iot-management-api-healthz-qps`.

Two more rules cover the dead-letter path rather than a single service. `monitoring/grafana/alerts/dlq-writes.json` (UID `iot-dlq-writes`, warning, `for: 1m`) fires when `sum by (job, stage) (rate(iot_dlq_publish_total{result="ok"}[5m]))` is `> 0`, meaning messages are being dead-lettered; `monitoring/grafana/alerts/dlq-write-failures.json` (UID `iot-dlq-write-failures`, critical, `for: 0s`) fires on the same expression with `result="error"`, which means the message reached neither the normal path nor the DLQ: the consumer stays blocked on that offset and `device-worker` exits and restarts (see `docs/adr/0004`). Both live in the `IoT DLQ` group, notify through the same contact point, and link to the `iot-pipeline` dashboard without a panel id because that dashboard has no DLQ panel yet — the link opens the dashboard, not a chart of the firing series. The metric is seeded for every stage, so the expressions evaluate against series that exist before the first dead letter. How long a dead letter stays replayable is set by `KAFKA_DLQ_RETENTION_MS` (default 7 days), applied only when this release creates `iot.dlq`. Import with the same POST command, replacing the filename.

### Dead-letter replay runbook

`iot.dlq` has no consumer on purpose: replay is only correct once the failing stage has been fixed, a replayed command re-sends its MQTT downlink to the device, and automatically pushing a backlog back through the pipeline during an incident amplifies it. See `docs/adr/0006`. When either DLQ rule fires:

1. Identify the stage and the failure. The alert description names the stage; to see the records, start with a dry run, which republishes nothing and does not move the consumer group:
   `kubectl exec -n iot deploy/device-worker -- /usr/local/bin/dlq-replay -brokers <bootstrap>:9092 -stage <stage> -dry-run`
2. Fix the root cause first. A record replayed into a path that is still broken lands back in the DLQ, and a replayed command makes the device act again.
3. Replay that stage:
   `kubectl exec -n iot deploy/device-worker -- /usr/local/bin/dlq-replay -brokers <bootstrap>:9092 -stage <stage> -limit 100`
4. Confirm the stage is drained by repeating the dry run. The tool prints `scanned/replayed/skipped` and exits when the topic has been idle for `-idle-timeout` (default 5s).

Each stage has its own consumer group (`iot-dlq-replay-<stage>`), so a targeted run cannot hide another stage's records; `-group` overrides it when a deliberate full rescan is wanted. Records are replayable only within `KAFKA_DLQ_RETENTION_MS` (default 7 days): a fix deferred past that window loses them permanently, and the alert is the only warning. The health-check rate itself hovers near 0.3, so sampling jitter may cause repeated firing/resolution.

### DingTalk Notification Template

`monitoring/grafana/notifications/dingtalk.tmpl` defines `iot.dingtalk.title`, `iot.dingtalk.message`, and `iot.dingtalk.payload`, stored locally in Grafana's `iot.dingtalk` template group. Contact-point references live in `dingtalk-contact.json`; that snippet excludes the URL and must not be applied over a complete contact point.

- The title contains the fixed keyword `grafana`, the firing/resolved state, the rule name, and the alert count.
- The contact point is still named "钉钉" (DingTalk), uses the Webhook integration type, and POSTs DingTalk Markdown JSON directly to the original bot URL via a Custom Payload — the native DingDing whole-card-jump ActionCard (whose singleURL always jumps to the alert list) is not used. No forwarding service is needed.
- The body shows, per instance, severity, service, route, HTTP status, summary, details, and firing/resolved times in UTC+8; optional fields without values are omitted. The JSON is encoded via `data.ToJSON` rather than manual string concatenation, so quotes and newlines are handled correctly.
- Links to the chart, dashboard, rule, runbook, and a temporary silence are rendered per rule, with at most 10 instances per message. Links inherit Grafana's external URL — currently localhost; other devices need a reachable address configured separately.
- `disableResolveMessage: false` enables resolved notifications; this template normalization does not change rule thresholds, evaluation intervals, grouping, or repeat frequency.
- Deployment order: save the template first via `PUT /api/v1/provisioning/templates/iot.dingtalk` (`X-Disable-Provenance: true` preserves UI editability), then apply the contact-point snippet. The webhook URL is a protected configuration: restrict contact-point read permissions; do not print it, export it into the repo, or commit bot tokens.
- Prefer editing the template in the notification template group. An already-open contact-point edit page must be refreshed before saving, to avoid the stale form overwriting the template reference.

After setting `GRAFANA_ADMIN_PASSWORD`, run `python3 scripts/test-grafana-notification-template.py -v` to verify firing, resolution, missing fields, multi-instance truncation, Markdown JSON, and the four standalone links via the local Grafana template-preview API — no DingTalk messages are sent. Use `GRAFANA_URL` and `GRAFANA_USER` to target another instance. Historical DingTalk cards do not update with the template, so verify on new messages; a contact-point test notification may lack the rule's GeneratorURL and therefore omit "View rule" — only real rule notifications include that link.

## Helm Deployment

The repo ships a Helm chart: [`charts/iot`](charts/iot)

```bash
helm upgrade --install iot charts/iot -n iot --create-namespace --wait --timeout 180s
```

One-shot local script:

```bash
scripts/helm-deploy-local.sh
```

By default the script deploys only the applications:

- `management-api`
- `iot-core`
- `telemetry-ingestor`
- `device-worker`

By default the script first checks from inside a k8s Pod that the external PostgreSQL, Kafka, EMQX, and TDengine ports are reachable. If the target environment uses cloud services or CI where this check is unnecessary, disable it:

```bash
CHECK_EXTERNAL_DEPS=0 scripts/helm-deploy-local.sh
```

The current Helm deployment contains only the applications and their shared configuration. PostgreSQL, Kafka, TDengine, Prometheus, Grafana, and demo are managed by independent platforms or local Docker Compose; EMQX is managed by a separate Operator release. None of them ship in the business Helm release, and there are no built-in dependency templates that can be re-enabled.

### iot-core gRPC mTLS

The `iot-core` gRPC port (9001) supports mutual TLS: when enabled, the server requires client certificates, and only callers holding the `management-api` client certificate can connect — no longer relying solely on NetworkPolicy for namespace isolation.

- Driven by environment variables: `IOT_CORE_TLS_CERT` / `IOT_CORE_TLS_KEY` / `IOT_CORE_TLS_CA` (same on server and client); the client can additionally override the verification name with `IOT_CORE_TLS_SERVER_NAME`. When all three are unset the connection stays plaintext (compatible with bare local runs); setting only some of them makes the process fail at startup.
- Enable in Helm via `grpcTLS.enabled=true`; the Secret (default `iot-grpc-tls`) must contain `ca.crt`, `server.crt`, `server.key`, `client.crt`, `client.key`, mounted at `/etc/iot/grpc-tls` in both Deployments.
- The local script `scripts/helm-deploy-local.sh` enables mTLS by default: it automatically calls `scripts/gen-grpc-certs.sh` to generate a local self-signed CA plus server/client certificates (output to `deploy/grpc-certs/`, gitignored) and creates the Secret. Disable with `GRPC_TLS_ENABLED=0`.
- In production, use certificates issued by a real CA or cert-manager, and note that Pods must be restarted for rotated certificates to take effect.

### Reliability compensation and tenant access

`MANAGEMENT_API_TOKEN` grants operator access. Optional `MANAGEMENT_API_TOKENS`
contains a JSON object mapping token to tenant (`{"token-a":"tenant-a"}`), stored
in the runtime Secret; the local script accepts `IOT_MANAGEMENT_API_TOKENS`.
Tenant tokens can enumerate their own devices and access tenant-scoped device,
command and telemetry resources. Global tenant management requires an admin token.
All business requests authorize the path tenant shared by authorization and handlers.

Worker retries up to 500 persisted, unwritten telemetry records every 30 seconds,
using an indexed ID cursor and excluding the last two minutes. Tenant filtering
precedes LIMIT. `command.ack` replay requires `POSTGRES_DSN` and applies ACK state
without sending a command. `mqtt.kafka` replay converts the MQTT envelope to a
Kafka telemetry record; invalid MQTT records cannot be blindly replayed. Delivered
and terminal commands skip downlink replay, but devices must still deduplicate by
command ID. See ADR 0007 for the remaining at-least-once failure windows.

`/healthz` checks liveness; `/readyz` checks PostgreSQL or the gateway's gRPC/core
and database path. Ingestor and worker additionally require an open MQTT connection
and confirmed QoS 1 subscriptions (every ACK filter for worker). Pending, rejected,
reconnecting or stopping subscriptions fail readiness; a reconnect must confirm
subscriptions again. All four services have PDBs. `kafka.topicPartitions` configures
new topics only; changing existing partitions is an operator action.

Run `scripts/port-forward-local-monitoring.sh` before starting Compose monitoring
for the first time. It provisions a namespace-scoped scraper token and CA. The
scraper verifies TLS over the kind network, discovers every Pod, and retains the
existing job labels. After a CA rotation rerun the script and recreate Prometheus.


## Request idempotency, durable telemetry and database migrations

POST /api/v1/tenants/{tenantId}/devices/{deviceId}/commands accepts an optional `Idempotency-Key` header (1–128 printable ASCII characters without spaces). Within a tenant, the same key, device and JSON payload returns the original command (HTTP 201) without another command or audit event. Different device/payload returns 409. A key stays reserved while its command row exists. Requests without a key retain their existing behavior; callers should reuse the key when retrying.

The telemetry ingestor disables automatic MQTT ACKs and persists a PostgreSQL inbox row before acknowledging. If Kafka publishing fails or the process is replaced, the worker compensates unfinished TDengine writes. When PostgreSQL is unavailable, a successful Kafka or DLQ write can also establish durability. If every sink fails, the delivery remains unacknowledged and the ingestor exits. Shutdown closes admission and drains pending tasks. This covers messages received by the application; offline devices and broker delivery still require an EMQX session policy.

The migrator embeds the core and energy SQL files under `migrations/` and applies them to PostgreSQL. All tables, constraints and indexes are created in one transaction under an advisory lock. Initialization can be repeated on the current schema. Run it with a migration role before deployment:

```bash
# Inject POSTGRES_DSN through the deployment environment.
go run ./cmd/migrate
```

Set `POSTGRES_AUTO_MIGRATE=false` for application processes using a DML-only database role; local development defaults to true. Images include `/usr/local/bin/migrate`. The production overlay `charts/iot/values-production.yaml` enables mTLS, HPA, node/zone spreading and Kafka RF=3, ISR=2, 6 partitions. Replace DNS names, image and Secrets, install metrics-server, and tune capacity through load tests. Existing Kafka partitions/replicas still require operator changes; this overlay does not provision HA dependencies.

CI runs isolated PostgreSQL regressions, REST→gRPC→database idempotency checks, vet, race, both Helm profiles and protobuf drift checks. The Kafka bootstrap matrix covers both `localhost:9092` and `127.0.0.1:9092` against a broker advertising `localhost`, including metadata readiness in both address caches. Locally, set `IOT_POSTGRES_TEST_DSN` to a dedicated test database before `go test ./...`; each database test owns and removes a separate schema. See ADR 0008.

Telemetry `payload` is required and must be a JSON object (an empty object is valid). MQTT, REST and gRPC ingress reject missing, null, array or scalar payloads; gRPC returns `InvalidArgument` and REST returns HTTP 400. The MQTT telemetry subscription must actually receive QoS 1; missing, rejected or downgraded SUBACK grants fail the ingestor, including reconnects.

Runtime PostgreSQL operations propagate caller cancellation and have a default five-second cap; schema migration keeps its separate maintenance budget. Command expiry/recovery sweeps process up to 500 rows per transition with `FOR UPDATE SKIP LOCKED`, so a locked command does not prevent unrelated dispatch. State changes and audit events remain atomic; skipped rows are retried in later sweeps.

DLQ writers use a 2 MiB batch limit to fit base64 and metadata around the existing roughly 1 MiB business messages. Startup raises DLQ `max.message.bytes` to at least 2 MiB while preserving larger operator overrides; other topics remain unchanged. Replay readers accept up to 10 MB. Original bytes are retained in `valueBase64` without truncation; larger wrapped records still fail without acknowledgement.

Ingress stamps the server receive time. Kafka telemetry consumers and manual replay require `TelemetryRecord.receivedAt`. The worker sends records missing this field to `telemetry.decode`. For an `mqtt.kafka` dead letter, replay converts the original MQTT envelope using its required server-side `occurredAt`. Device state updates `last_seen_at` and `last_msg_id` together only when receive time advances.

## Development Guidelines

- `tenantId` must flow through every write and query path
- Kafka consumers must be designed idempotently
- TDengine holds time-series data; PostgreSQL holds business metadata and state
- Keep the command state machine as `created -> published -> sent -> acked / timeout / failed`
- Keep logical multi-tenant isolation; avoid premature sharding
- The demo simulator currently runs as an external traffic generator and is not part of the business Helm release

## Runtime and input constraints

TDengine initialization and individual writes are bounded by `TDENGINE_WRITE_TIMEOUT`
(default `5s`, Helm `tdengine.writeTimeout`). Consumer/compensation cancellation
interrupts in-flight HTTP requests; unfinished records keep their pending marker.
Kafka topic setup bounds connection I/O and cancellation to each attempt, and the
60-second retry budget includes backoff. Worker starts business processing only
after every ACK topic grants QoS 1; rejected, downgraded or timed-out subscriptions
fail the worker, including subscription failures on reconnect.


The runtime image includes public CA roots for HTTPS clients. Local deployment now
requires Python 3 to JSON-encode EMQX callback headers without changing token bytes.
Device secrets must contain 1–72 UTF-8 bytes. Command and telemetry JSON rejects
NUL characters, unpaired UTF-16 surrogates and numbers outside JSONB storage limits;
these input errors return HTTP 400. Pagination requires a complete integer, and
request bodies must contain exactly one JSON document.

Command admission checks the full encoded message and its PostgreSQL JSONB form
against the 1 MiB Kafka budget with 1024 bytes reserved for transport overhead.
Topic initialization errors and partition/replica drift block startup; all producers
disable automatic topic creation. Fix existing topic assignments before upgrading
a deployment that changes these settings. TDengine writes integer milliseconds independently of the connection timezone.


Device credentials cannot use MQTT ClientIDs reserved for worker, ingestor or demo
services (base names and hyphen-suffixed forms).

JSONB preflight budgets the expanded numeric/text representation without building
giant decimal strings. Telemetry payloads have a conservative 1 MiB minus 4096
bytes budget; other JSONB inputs are limited to 1 MiB. New tenant names are nonblank,
1–256 UTF-8 bytes; product IDs are 1–64 ASCII identifier characters. PostgreSQL normalization is checked again before telemetry INSERT. Inputs
that exceed the budget return HTTP 400. Existing oversized rows are not rewritten.
Tenant/device/command/telemetry lists use count and a 2 MiB response budget, with
keyset cursors pointing to the last returned record; pages may be shorter than
pageSize. The default 4 MiB gRPC receive limit is unchanged. An oversized historical
single record fails with an explicit precondition error and needs operator repair.

Kafka setup attempts other configured bootstrap endpoints after a failure within
the shared deadline. Timeout/recovery scans run independently of command publishes.
The gateway explicitly enables gRPC client tracing; readiness probes stay unsampled.

TDengine databases must use `ms` precision. Startup checks existing databases and
rejects `us`/`ns` before consumption; create a separate millisecond database rather
than changing units underneath stored data. Compensation skips structured
timestamp-range rejections while retaining the PostgreSQL row pending for repair
and later sweeps, so an out-of-retention record cannot starve healthy later rows.
HTTP traces record only method, route template and status, including 401/404;
raw queries, identifiers and headers are excluded for every exporter.

## Change history

| Series | Main capabilities and modules |
| --- | --- |
| **1.x** | Established device connectivity and command acknowledgements. The `admin`, `ingress`, `worker`, and `demo` modules provided a multi-tenant REST API, MQTT telemetry ingestion, Kafka processing, PostgreSQL state, TDengine time-series writes, and device simulation. |
| **2.x** | Split `management-api` from `iot-core`, with gRPC and Kubernetes Service DNS. Expanded Helm deployment, tenant authorization, and device ACLs. Added a durable telemetry inbox, command idempotency and retries, dead-letter alerts and replay, and command tracing. |
| **3.x** | Introduced the independent `ops-agent` for read-only diagnosis using command state, Prometheus metrics, and Tempo traces. Added automatic evidence collection for Grafana alerts, optional AI analysis and supplemental DingTalk notifications, and an operations console with tenant grants and auditing. |

[View all version tags](https://github.com/eason2865/iot/tags)

## Contributing

Issues and Pull Requests are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) before getting started.

We recommend running before submitting:

```bash
go test ./...
```

For security issues, see [SECURITY.md](SECURITY.md); do not disclose vulnerability details in public Issues.

## License

This project is licensed under the [Apache License 2.0](LICENSE).
