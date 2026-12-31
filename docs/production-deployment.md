# IoT Platform Production Deployment Guide

English | [简体中文](production-deployment.zh-CN.md)

## Target Architecture

Production is deployed by responsibility; not all components live in a single business Helm release:

- `iot` namespace: the four stateless business services and the optional read-only ops-agent.
- `emqx` namespace: the device MQTT long-connection cluster.
- `observability` namespace: Prometheus, Grafana, a Tempo query/OTLP endpoint for command tracing, and an optionally enabled Alertmanager.
- Data and messaging platforms: PostgreSQL, Kafka, and TDengine are managed by independent platform teams or by their respective Operators, and must not be tied to the business services' lifecycle.

`charts/iot` deploys the four business services and, when enabled, ops-agent in the `iot` namespace. The cluster control plane's etcd is managed by the Kubernetes platform; this project no longer deploys a business etcd. `management-api` discovers ready Core Pods through the headless `iot-core-grpc` Service and rotates RPCs across connected replicas.

The management gateway serves the browser console and the business REST API. Business services, the console and the alert queue connect to the same PostgreSQL database under distinct runtime roles via `POSTGRES_DSN`, `CONSOLE_DB_DSN` and `OPS_ALERT_DSN`. [System architecture](images/architecture.svg) · [Console setup and screenshots](console.md)

Publish versioned binaries to an artifact repository using a deploy-only publisher. Back up the S3 firmware and telemetry archive buckets independently. The IoT database holds signed manifests and rollout results. Give terminals stable, trusted HTTPS URLs that support byte ranges. Separate repository administration, artifact publication and signing credentials. The loopback Compose download endpoint serves local simulations. Production fleets requiring per-device download authorization need an authenticated distribution endpoint and hardware acceptance of install conditions, self-test and rollback. [Firmware operations](ota.md)

Set `ota.downloadOrigin` to verify previously uploaded objects using authenticated SDK reads. Leave `ota.uploadOrigin` empty to disable presigned browser uploads. In AWS China, [presigned URLs require an ICP license](https://docs.amazonaws.cn/en_us/aws/latest/userguide/s3.html) for the resource owner. Choose [unique shared-namespace bucket names](https://docs.amazonaws.cn/AmazonS3/latest/userguide/bucketnamingrules.html) within the `aws-cn` partition.

## Production-to-Local Mapping

Local is not a production substitute, but it mirrors production deployment boundaries: capabilities that would be purchased or managed are simulated with single Docker instances, while capabilities that would run on self-managed Kubernetes are actually deployed to local Kubernetes. This validates networking, service discovery, credential injection, and release boundaries early — without faking high availability or multi-AZ behavior.

| Capability | Production recommendation | Local equivalent |
| --- | --- | --- |
| Kubernetes control plane | Managed Kubernetes; the platform owns control-plane etcd | Docker Desktop Kubernetes; no business etcd deployed |
| Business services | The `iot` namespace in Kubernetes | Also deployed to the `iot` namespace in local Kubernetes |
| EMQX long connections | The `emqx` namespace in Kubernetes, cluster managed by the EMQX Operator | Same Operator, namespace, PVCs, and Service DNS; limited to a single Core node by the community license |
| PostgreSQL, Kafka, TDengine | Prefer managed data/messaging/time-series services | Docker Compose containers simulating private managed endpoints |
| Firmware repository | CI publishes immutable versions, terminals download over HTTPS | Optional OTA Compose profile with SeaweedFS and a persistent filestore |
| Cross-cluster registry and config | Managed registry/config center, enabled as needed | Single cluster today, no registry; integrate once the cross-cluster design is settled |
| Metrics, dashboards, alerting | Prefer managed observability services | Prometheus and Grafana in Docker Compose; configuration managed via Git/Provisioning |
| Public API and MQTT entrypoints | Managed L4/L7 load balancers, gateways, and TLS | Compose forwards the management API to host port 18080. Docker Desktop exposes MQTT through the EMQX LoadBalancer on port 1883. |

## Cross-Cluster Principles

- Synchronous calls within a cluster always use Kubernetes Service DNS; no business etcd or registry is introduced.
- Cross-cluster traffic first goes through private connectivity, global traffic management, and gateways, then uses a managed registry/config center for dynamic backends as needed.
- A registry stores service instances and configuration; it does not carry device MQTT long connections. Devices always reach EMQX through an L4 load balancer.
- For multi-region, prefer an independent Kubernetes cluster per region with local service discovery, rather than concentrating all business calls on a single cross-region registry.

## Service Inventory and Recommendations

| Service | Responsibility | Recommended location | Recommended approach |
| --- | --- | --- | --- |
| API Gateway / Ingress | TLS termination, authentication, rate limiting, public API entrypoint | Platform gateway namespace | A highly available Gateway or Ingress Controller deployed uniformly by the platform; expose only `management-api` as the HTTP API. The current chart does not install a gateway. |
| `ops-agent` | Tenant command diagnosis, Grafana alert analysis and report delivery | `iot`, optional | Separate Deployment, ClusterIP and credentials. Optionally connects to an inference endpoint. |
| Tempo | Ingest and query sampled traces | Observability platform | Expose OTLP ingestion and HTTP query endpoints; size retention for the site. |
| `management-api` | REST API, auth boundary, calls the core service | `iot` | Kubernetes Deployment; in production at least 2 replicas with HPA, PDB, rolling updates, and topology spread. Calls Core via `dns:///iot-core-grpc:9001`. |
| `iot-core` | Core gRPC business: tenants, devices, commands, status | `iot` | Kubernetes Deployment; in production at least 2 replicas with HPA, PDB, rolling updates, and topology spread. A headless Service publishes gRPC endpoints. The `iot-core` ClusterIP retains the auth, metrics and gRPC ports. |
| `telemetry-ingestor` | Validates MQTT telemetry, persists an inbox record in PostgreSQL and publishes to Kafka | `iot` | Kubernetes Deployment. Scales via EMQX shared subscriptions with a unique MQTT Client ID per Pod; the current chart defaults to 2 replicas with both already configured. The chart has a PDB plus optional HPA and topology spread; enable the production overlay and tune through load tests. |
| `device-worker` | Kafka consumption, state/time-series persistence, command delivery, ACK updates | `iot` | Kubernetes Deployment. Scales via Kafka partitions and consumer groups; the ACK MQTT subscription uses a shared subscription with the Client ID uniquified by Pod name. The chart defaults to 2 replicas; the worker checks device downlink eligibility and atomically acquires a PostgreSQL delivery lease before publishing. Devices deduplicate command IDs when an expired lease leads to another attempt. Further scaling still requires more Kafka partitions (`kafka.topicPartitions`, applied only at topic creation). |
| EMQX | MQTT access, sessions, subscriptions, device long connections | `emqx` | A standalone EMQX cluster managed by the EMQX Operator; at minimum multi-node with anti-affinity, PDB, rolling upgrades, and TCP load balancing. Device long connections enter EMQX through an L4 load balancer, not business Pods. EMQX 5.9+ clusters require a license Secret. See the repo manifest [`deploy/emqx/cluster.yaml`](../deploy/emqx/cluster.yaml). |
| PostgreSQL | Business state, online telemetry payloads, deduplication receipts, minute counts and the device alarm outbox | Independent data platform | Prefer managed HA PostgreSQL; when self-hosting, use a supported PostgreSQL Operator with primary/standby, backups, PITR, monitoring, and regular restore drills. |
| Kafka | Async event streams: telemetry, commands | Independent messaging platform | Prefer managed Kafka; when self-hosting, use a Kafka Operator with at least 3 brokers across failure domains, replication factor, idempotent producers, and consumer-lag monitoring. Business consumers must remain idempotent. |
| TDengine | Per-device measurements and message digests | Independent time-series platform | Use a managed service or a standalone TDengine cluster; when self-hosting, use a supported Operator/Helm with persistent volumes, backups, pinned versions, and restore drills. Must not share a lifecycle with `device-worker`. |
| Prometheus | Metrics scraping, rule evaluation, short-term metrics storage | Prefer managed observability | Prefer a managed metrics service; for self-hosting, use the Prometheus Operator in the `observability` namespace with ServiceMonitor/PodMonitor, persistent volumes, alert rules, and retention sizing. |
| Grafana | Dashboards, alert rules, contact points, notification policies | Prefer managed observability | Prefer managed dashboard/alerting services; for self-hosting, deploy independently of the business release and manage data sources, dashboards, and alert templates via Provisioning/Git. For HA, use an external shared database — never the in-container SQLite. |
| Alertmanager | Prometheus alert dedup, grouping, silencing, routing | `observability`, as needed | Deploy as an HA cluster when alert rules are evaluated centrally by Prometheus, routed by team, on-call, and escalation policy. This project's alerting is currently managed by Grafana Alerting — do not run two notification pipelines for the same rule. |
| `demo` | Local traffic generation, integration testing, load testing | Not in production | Run only in development, staging, or a dedicated load-test environment with dedicated tenants and rate limiting; never connect it to production MQTT, Kafka, or databases. |

## Service Discovery and Connection Principles

- Helm sets `IOT_CORE_ENDPOINTS` to `dns:///iot-core-grpc:9001`. The gateway requests a DNS refresh every 30 seconds and uses `round_robin` across connected, ready replicas. DNS caching and connection setup delay changes after scaling or readiness transitions. The mTLS certificate name remains `iot-core`.
- Core startup and liveness probes check gRPC port 9001. Readiness uses `/readyz` on port 9101 and returns 503 if the PostgreSQL ping fails or takes longer than two seconds. Kafka and TDengine outages do not remove Core from discovery. Monitor backlog and writes separately.
- Check Pod addresses with `kubectl -n iot get endpointslices -l kubernetes.io/service-name=iot-core-grpc -o wide`, then compare gRPC request counts across replicas. Round robin balances call counts. Differences in call duration can still lead to uneven CPU usage.
- PostgreSQL, Kafka, TDengine, and EMQX are all reached through stable internal DNS names or private network entrypoints; connection credentials are managed as Secrets and must never be baked into images, chart defaults, or the repository.

## Production Go-Live Baseline

1. Business services are configured with readiness/liveness/startup probes, resource requests/limits, PDBs, HPAs, and topology spread across nodes/AZs.
2. All images use immutable versions or digests — never `latest` in production; releases go through CI builds, image scanning, and Helm render validation.
3. EMQX, PostgreSQL, Kafka, and TDengine each get capacity, availability, latency, error-rate, and backup/restore monitoring; scaling, eviction, and upgrades of device TCP long connections are rehearsed with a connection-migration strategy.
4. Prometheus handles metrics collection and Grafana handles dashboards and the current alerting pipeline; notification channels are configured per team, on-call, and escalation policy, with regular tests of firing and resolved messages.
5. Regularly run restore drills for PostgreSQL, TDengine, and Grafana data; design Kafka replay around retention policies and consumer offsets.

## Security, Reliability, and Data-Model Baselines

- MQTT authentication uniformly calls back into `iot-core`'s internal auth endpoint; the device username is `tenantId:deviceId`, device secrets are supplied at registration or rotation, and the database stores bcrypt hashes. EMQX runs with `authorization.no_match=deny`, and precise tenant/device ACLs are issued by the auth response. In production, additionally protect the callback endpoint with NetworkPolicy, service-identity authentication, and TLS.
- `/healthz`, `/readyz`, and the MQTT schema are public. Tenant management endpoints under `/api/v1/tenants` require a bearer token from the runtime Secret. Browser operators sign in at `/console/`; edge collectors authenticate to `/device-api/` with device credentials. Optionally, `MANAGEMENT_API_TOKENS` binds tokens to specific tenants so a leaked tenant token cannot reach other tenants' data.
- Ordinary commands default to a 300-second dispatch window. Core and Worker both check `expiresAt` before starting a new attempt. The dashboard splits `iot_command_timeouts_total` by reason. Check broker delivery for `delivery_unknown` and the device response for `ack_deadline_elapsed`. PostgreSQL supplies the reference time for expiry, leases, ACK deadlines and device online status.
- MQTT ingress captures the device activation version before it waits for a device lock. Retries keep that version. Samples from an earlier activation, or recovered without a database snapshot, populate history only. Check for a fresh sample from the current activation before diagnosing a missing online transition.
- Command creation first writes the `created` state to PostgreSQL; `iot-core` replicas claim leases via `FOR UPDATE SKIP LOCKED`, transition to `published` after a successful Kafka publish, then to `sent` (with a deadline) once the worker receives the broker’s QoS 1 PUBACK, to `timeout` if the deadline passes without an ACK, and ACKs write `command_ack` and `command_events`. Command IDs use UUIDv7 for sortability and cross-replica uniqueness. The worker must have reserved a delivery attempt before the first ACK. A fast device result can commit before the worker records `sent`.
- Each Worker that consumes commands uses two MQTT connections. Reserve two unique client IDs per replica. The original client subscribes to ACKs and shadow requests. The command publisher appends `-downlink` to that ID. If it disconnects or times out waiting for PUBACK, the Worker replaces only the publisher. Delivery remains uncertain. Check the device result and the admission lease by command ID before taking further action.
- Core serves device authentication and PostgreSQL-backed APIs while Kafka topics are being prepared. Queued commands can expire while Kafka is unavailable. REST telemetry that was stored but could not be published returns a retryable service error.
- While Kafka is offline, a healthy PostgreSQL and EMQX allow the ingestor to keep storing valid MQTT telemetry and a restarted worker to accept device results for previously sent commands. The worker fills missing TDengine rows from the inbox. During Kafka startup, the ingestor retries unacknowledged telemetry after a PostgreSQL write timeout. Only unexpired commands resume dispatch after recovery. The ingestor commits malformed and identity-mismatched MQTT messages to PostgreSQL before acknowledging them. After Kafka recovers, any ingestor can forward pending records to `iot.dlq`. Delivery is at least once.
- The Worker starts command delivery, ACK processing and fleet maintenance while TDengine is unavailable. PostgreSQL retains accepted telemetry for the compensation scan, which resumes after the time-series schema is verified. A worker restarted while EMQX is offline still scans for offline devices and queues notifications. It also backfills accepted telemetry whenever PostgreSQL and TDengine are available. Kafka telemetry consumption and lag monitoring start independently. The Worker checks the publisher connection and ACK subscriptions both before taking a delivery lease and before publishing.
- Ingestors collect up to 16 small live samples from distinct devices over at most 15 ms for one PostgreSQL commit. Backfill, payloads over 64 KiB and retries with a receipt timestamp go directly through individual admission. Active rules, duplicate messages or lock conflicts roll back the batch before individual processing. Compare the `mqtt_batch_commit` and `mqtt_batch_fallback` stages of `iot_pipeline_duration_seconds_count` to track batches committed and retried individually.
- Set live telemetry concurrency per Worker with Helm `deviceWorker.telemetryConcurrency` or `DEVICE_WORKER_TELEMETRY_CONCURRENCY` (1–64, default 6). The effective limit is capped at the pool size minus three, with a minimum of one. Commands, ACKs and compensation share the same pool. This cap does not guarantee dedicated connections.
- Workers process up to 16 telemetry records per batch in partition order. Full batches are eligible for scheduling immediately. Partial batches become eligible on a 20 ms tick. Workers commit completed offsets every 50 ms. Command offsets are committed synchronously per record. If a command offset commit fails transiently or the Kafka coordinator changes during processing, the affected reader stops its partition handlers and rejoins from committed offsets. The other reader, MQTT acknowledgements and background compensation can continue. Check `iot_device_worker_total{kind="command",result="commit_error"}` together with group lag. Delivery admission checks the stored attempt before any replay can publish to MQTT. If a worker exits before a commit, it may consume the same telemetry again. Check receipts by tenant, device and message ID. Identify duplicate dead letters by source topic, partition and offset.
- Kafka records with decoding, storage or delivery errors requiring replay go to `iot.dlq`; the original consumer offset is committed only after success. Follow the [dead-letter replay](local-development.md#dead-letter-replay) procedure before running `dlq-replay -stage <stage> -limit N -confirm <token>`. The CLI logs permanently unusable records with their DLQ partition, offset and reason, then advances the replay group. The CLI skips post-admission command failures (`command.topic`, `command.encode` and `command.mqtt`). Their delivery sequence has already been consumed. The dispatcher handles eligible retries. The CLI skips ACKs for unknown or unattempted commands and ACKs that conflict with an existing result, leaving the original result intact. Transient persistence or publish failures leave the offset available for retry. `-dry-run` preserves offsets.
- Tenant and command lists use keyset cursor pagination with a page-size cap of 100; never pull entire tables through the REST layer.
- The Worker writes digests of PostgreSQL `payload::text` to `telemetry` and validated model measurements to `telemetry_points`. Subtables are scoped by tenant, device and metric. The key combines timestamp and message ID. Core uses the read-only `TDENGINE_READ_DSN` for charts, CSV, forecasts and vehicle reports. Configure TDengine KEEP and backup coverage for the full query horizon.
- The current source and build baseline is Go `1.27.5` as specified in `go.mod`; production image builds should install the same toolchain in CI and lock dependency checksums.

## Current Chart vs. Production

The current `charts/iot` is a locally runnable, applications-only chart that by default deploys all four services — `management-api`, `iot-core`, `telemetry-ingestor`, and `device-worker` — at 2 replicas each, with a PDB (`minAvailable: 1`) per service, connecting to external dependencies. The external Ingress or L7 gateway, EMQX, PostgreSQL, Kafka, TDengine, Prometheus, Grafana, Alertmanager, and demo are deployed separately.

Before going to production, build these platform services separately per this guide, enable HPA/topology spread through the production overlay, and configure TLS/Secrets, capacity baselines, and disaster-recovery drills (the chart already ships PDBs for all four business services). Scaling `device-worker` additionally requires Kafka partition planning (`kafka.topicPartitions`).

## Implemented reliability and monitoring baseline

`iot_kafka_setup_issue` reports topic initialization. Zero means ready, 1 means waiting and 2 indicates a configuration conflict. When too few brokers are online to create a topic, setup retries with backoff until enough brokers join. It preserves the requested replication factor. A different replica count on an existing topic is a conflict. The [Kafka setup alert](../monitoring/grafana/alerts/kafka-setup.json) fires after one minute. For a conflict, check partition count, replication factor and minimum in-sync replicas against the affected instance logs. Correct the configuration and restart the service. Track runtime outages separately through publish failures and consumer lag.

The [overview dashboard](../monitoring/grafana/dashboards/iot-overview.json) uses a five-minute window. ACK processing success includes idempotent duplicates and valid reports of execution failure. On-time first results and timeouts use their combined count as the denominator. Device execution success uses all first persisted results, including late results. Empty denominators yield no data.

Each Core runs up to four independent dispatches. An eligible command being published or waiting for retry blocks later publications for that device. Allow database connections for claims, completion writes and expiry scans alongside normal request traffic.

All four application Deployments now have a PDB. Gateway readiness checks the
core/SQL path; the ingestor and worker check PostgreSQL connectivity and MQTT subscriptions, while liveness
remains separate. Local Prometheus discovers and scrapes all Pods through a
namespace-scoped apiserver proxy role with CA verification, retaining service job
labels. Production should use direct Pod scraping through its observability stack.

Each alert-enabled Agent processes up to two jobs concurrently. Evidence and model calls may take up to 45 seconds of each 65-second job budget. Scrape the Agent's internal `/metrics` endpoint for `iot_ops_alert_ready_age_seconds`. This reports how long the oldest claimable job has waited, excluding active leases and retry backoff.

The optional Ops Agent exposes liveness at `/healthz`. If `/readyz` returns 503 with alert analysis enabled, check that the Agent runtime role can connect to PostgreSQL and read the queue table. Verify the table structure against the [initialization script](../db/init.sql). Command diagnosis alone can run without the queue.

Optional tenant tokens are a JSON token-to-tenant map in the runtime Secret.
Listing tenants requires the global management token. Kafka partition count is configurable
for newly created topics; live partition/replica changes remain operator actions,
while managed dynamic config entries are reconciled at startup. Command publishing
skips delivered/terminal states; bounded ACK retries and manual ACK replay preserve
existing terminal semantics. Telemetry compensation uses the PostgreSQL completion
marker. A device can receive the same command ID after a delivery lease expires. Deduplicate it on the device. [Command execution and recovery](api-contract.md#execution-results)

### Backlog and connection budgets

Use the [Pipeline dashboard](../monitoring/grafana/dashboards/iot-pipeline.json) to compare outstanding counts and oldest ages, Kafka lag, device availability, SQL connection waits and command P95/P99. Latency covers creation to the first device result, including late results and excluding commands without results. The online ratio uses active devices with credentials and a five-minute window. Compute the ratio within a replica, then select the latest successful database snapshot. An empty population has no ratio. Use the maximum for shared backlog counts. Check sample health before interpreting missing series.

The production HPA scales on CPU. When Kafka lag keeps growing, check partition count and spare database connections before adding Workers, then compare processing rates. If lag falls while `iot_backlog_oldest_seconds{queue="tdengine"}` keeps rising, check TDengine writes and PostgreSQL completion updates for errors. Use `sum by (kind) (rate(iot_device_worker_total{kind=~"telemetry|telemetry_compensate",result="ok"}[5m]))` to track live processing and compensation separately.

With KEDA and resource metrics installed, enable `autoscaling.enabled` and `autoscaling.worker.keda`. Point `autoscaling.worker.prometheus` at a Prometheus endpoint scoped to this deployment. The ScaledObject replaces the Worker CPU HPA and uses consumer lag, TDengine backlog count and age, CPU and memory. Limit replicas to topic partitions. Scale-down stabilizes for 300 seconds. Both telemetry and command consumers need at least one complete sample each. If either is missing, the Kafka query returns no result. KEDA treats this as a metric error to avoid scaling down on a partial total.

- Import the [Grafana rules](../monitoring/grafana/alerts) and route them through your notification policies. Initial thresholds are 60 seconds for command dispatch and overdue offline scans, 300 seconds for TDengine writes and Webhook delivery, any quarantined telemetry or exhausted delivery, or 10000 outstanding offsets per group and topic. Each condition must persist for one minute. Tune to your traffic and service objectives.
- Each Worker scans up to ten batches of 100 offline devices every five seconds. Four concurrent Webhook senders preserve ordering per alarm. TDengine compensation leases receipts at least two minutes old, up to 128 rows and 8 MiB of payload per page. The next scan follows after 100 ms on success or 30 seconds on idle or transient write failure. During sustained recovery, the worker checks the head of the queue for expired leases after eight pages or 30 seconds, whichever comes first, before resuming its forward scan.
- Set `maxOpen`, `maxIdle` and `lifetime` in `postgres.pools.<service>`, or use `POSTGRES_MAX_OPEN_CONNS`, `POSTGRES_MAX_IDLE_CONNS` and `POSTGRES_CONN_MAX_LIFETIME`. Idle connections default to the lower of ten and the open limit. Idle connections are retired after five minutes. Lifetime defaults to 30 minutes. At the production HPA maximum the business database pools allow 180 connections combined. Optional console pools add up to 72 and one alert queue replica adds five. Sum by physical database instance and reserve capacity for rollouts, maintenance and administration.

## Regional deployment

Deploy each region with its own databases, broker, buckets, secrets, monitoring and model endpoints. The [regional example](../charts/iot/values-regional.yaml) uses `eu-west-1`. Create a local `region.yaml` with the actual registry, hosts, TLS secrets, service accounts and bucket names. Render the overlays in this order before installing.

```sh
helm template iot charts/iot -n iot \
  -f charts/iot/values-production.yaml \
  -f charts/iot/values-regional.yaml \
  -f region.yaml
```

1. Follow the database and gRPC bootstrap steps below. Provide `CONSOLE_CONFIG` and `CONSOLE_DB_DSN` in the `iot-console` Secret. The console route serves only `/console`. Provision device APIs and [MQTT TLS](../deploy/emqx/README.md) separately. Align PostgreSQL and EMQX wait hosts and ports with the endpoints used by the services.
2. With `kafka.topicMode=external`, provision `iot.telemetry`, `iot.command` and `iot.dlq` first. The application checks metadata and partition count only. Set six partitions, replication factor three and minimum ISR two for this profile. Configure message limits of at least 1 MiB for the business topics and 2 MiB for the DLQ, and define DLQ retention. The default `manage` mode requires topic administration privileges.
3. Set `kafka.tls=true`. For [MSK IAM](https://docs.aws.amazon.com/msk/latest/developerguide/configure-clients-for-iam-access-control.html) use `kafka.sasl=MSK_IAM`, the actual `kafka.awsRegion` and the IAM bootstrap endpoints. For PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512 set `kafka.existingSecret` with `KAFKA_USERNAME` and `KAFKA_PASSWORD`. Supply a private CA bundle as `KAFKA_CA_PEM` if required. Use the same security settings for `dlq-replay` via the variables in [.env.example](../.env.example).
4. Create the referenced service accounts separately, for example using [EKS IAM roles](https://docs.aws.amazon.com/eks/latest/userguide/iam-roles-for-service-accounts.html). Grant topic and group access by service. For `ota.auth=aws` or `archive.auth=aws`, provide an HTTPS `S3_ENDPOINT` and explicit `S3_REGION`. The AWS SDK resolves credentials at runtime. Omit static S3 keys and scope the gateway and archive job to their own buckets. Firmware distribution is optional. The production archive job starts suspended.
5. For English background reports, use `alertAssistant.language=en` (`OPS_LANGUAGE=en`) when enabling the agent. Verify model, log export and notification destinations before routing customer data. Exercise a regional login, MQTT command and acknowledgement, Kafka recovery, signed firmware read and archive restore before rollout.

### Console entrypoint

Set a unique `email` for each account in `CONSOLE_CONFIG.users`, including the initial administrator. Local account creation checks email format and uniqueness only. It sends no verification email and makes no mailbox lookup.

For a [persistent directory](console.md#启用持久化人员目录和操作审计), enable `console.managedAccess` and set `CONSOLE_DB_DSN` to the console runtime account. The gateway imports `users` only when the directory is empty. Under People and roles, administrators can then edit email addresses for other local accounts and assign roles and individual actions per tenant.

For [OIDC sign-in](console.md#oidc-统一登录), register the exact HTTPS callback `/console/api/oidc/callback` with the provider. Add `oidc` with `issuer`, `clientId`, `clientSecret` and `redirectURL` to the shared `CONSOLE_CONFIG` Secret. Keep the callback query out of access logs. Allow discovery, token and signing key requests from every gateway replica.

The signed ID Token must include `email` and set `email_verified` to the boolean `true`. The gateway matches accounts solely by email, ignoring case and surrounding spaces. Only trust a provider that verifies ownership and prevents shared or reassigned addresses. Disable the console account before retiring an address.

In a persistent directory, new addresses receive an account with no tenant access by default. Use `oidc.defaultTenants` to grant initial read access. Static mode accepts only addresses in `users` and does not support `defaultTenants`.

The EKS example uses the [AWS Load Balancer Controller](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/ingress/annotations/) to create an internal ALB with a single HTTPS listener on port 443. Install the controller and provision a regional ACM certificate matching `ingress.host` for [certificate discovery](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/ingress/cert_discovery/). IP targets require connectivity from the ALB to pods on port 8080. Check target health at `/readyz` before pointing private DNS at the ALB.

Firmware registration can remain silent while the gateway verifies the object. The regional [ALB idle timeout](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/edit-load-balancer-attributes.html) is 310 seconds, allowing for the gateway’s 300-second write deadline. The HTTPRoute sets both request and backend request timeouts to 310 seconds. Use Gateway API v1.2.0 or later with a controller that supports [route timeouts](https://gateway-api.sigs.k8s.io/reference/api-types/httproute/#timeouts-optional). Check any intermediate proxy timeouts as well.

On self-managed Kubernetes, the following overlay binds to an existing Envoy Gateway HTTPS listener. Install the Gateway API and controller first. Configure the listener hostname, certificate and allowed namespaces on the Gateway. The chart creates only an [HTTPRoute](https://gateway-api.sigs.k8s.io/guides/user-guides/http-routing/). Verify that `Accepted` and `ResolvedRefs` are true. Route MQTT through a dedicated TCP load balancer and serve firmware from a separate HTTPS origin or CDN.

```yaml
ingress:
  enabled: false
gateway:
  enabled: true
  name: edge
  namespace: infra
  sectionName: https
  host: console.example.com
```

## Production overlay and database releases

The Chart injects runtime credentials per process. The ingestor receives PostgreSQL and MQTT credentials. Core receives a TDengine DSN for measurements. The worker additionally receives its TDengine DSN and optional fleet webhook settings. Each gRPC peer mounts the CA and its own certificate and private key.

The Worker tenant scope applies to MQTT ACK and shadow subscriptions, Kafka processing, offline evaluation and notification cleanup. If configured, `FLEET_WEBHOOK_TENANT` must be in scope. To process all tenants, omit `deviceWorker.tenantIDs` and leave `DEVICE_WORKER_TENANT_IDS` unset.

To restrict the Worker to specific tenants, use a list of strings in the Helm values file. A comma inside an ID belongs to that tenant.

```yaml
deviceWorker:
  tenantIDs: ["factory", "west,plant"]
```

Helm serializes this list as a JSON array. For a direct launch, use `export DEVICE_WORKER_TENANT_IDS='["factory","west,plant"]'`. An empty value, `[]`, `null`, a comma-separated string or any invalid tenant ID causes configuration validation to fail at render time or Worker startup.

Overlay `charts/iot/values-production.yaml` after replacing its internal DNS,
image and Secrets. It enables mTLS, four HPAs, node/zone spreading and startup
probes. New Kafka topics use 6 partitions, RF=3 and min ISR=2. Provide
metrics-server and sufficient fault domains; existing topic partitions/replicas
need separate operator changes. Spreading is a soft ScheduleAnyway constraint.

Provision an empty PostgreSQL database. Give the application, console and alert queue separate runtime accounts with CONNECT, no schema creation privileges and no shared role memberships. As the owner, run [db/init.sql](../db/init.sql) once from the repository root. Replace the example role names and omit settings for unused components.

```sh
PGOPTIONS='-c iot.app_role=iot_app -c iot.console_role=iot_console -c iot.agent_role=iot_agent' \
  psql "$OWNER_DSN" -X -v ON_ERROR_STOP=1 -f db/init.sql
```

One transaction creates the tables, indexes, functions, triggers and initial telemetry partitions. Only named roles receive grants. The application uses business tables, the console uses `console_*` and the Agent only uses `ops_alert_jobs`. Use the same database and schema for all three connections. Avoid broad grants on all tables. Services and replay tools never create tables.

Core samples the default telemetry partition directly, including when archiving is suspended. The initialization script grants the application role read access to `telemetry_records_overflow`. If `iot_telemetry_storage_sample_up` stays at 0, check the Core log and run `SELECT 1 FROM telemetry_records_overflow LIMIT 1` as the application role.

Use Idempotency-Key for command retries. To trace a delayed or missing telemetry sample, follow the same `tenant_id`, `device_id` and `msg_id` across three checkpoints.

| Checkpoint | Evidence | Where to look next |
|---|---|---|
| The publisher receives a QoS 1 PUBACK from EMQX | The broker accepted the publish. The Modbus edge collector keeps the sample queued until the device API reports receipt or permanent rejection. | If the inbox row is missing, check `telemetry_rejections` for the device and message ID. If neither table has a match, inspect broker sessions and subscriptions, ingestor logs and ingress dead letters. For ordinary publishers that rely on broker redelivery, check session persistence and message retention. |
| A matching row exists in PostgreSQL `telemetry_records` | The platform stored the payload. Check measurement delivery separately. On the normal inbox path the ingestor acknowledges its subscription after commit or recognition of an already persisted duplicate. | Check the row’s `tdengine_written` flag, Kafka telemetry consumption and worker compensation. |
| The row has `tdengine_written=true` | The worker completed the TDengine write and recorded its completion. | If the flag stays false, inspect worker writes, completion updates and compensation logs. A failed marker update can leave the flag false after a successful time-series write. |

The EMQX cluster manifests cap each subscription session queue at 8,192 messages. Budget memory for concurrently congested sessions, payloads and message metadata, then check headroom at peak load. If EMQX logs `dropped_msg_due_to_mqueue_is_full`, check drop counts by ingestor client ID and reconcile device message IDs with database receipts. Size subscription queues for burst rate, burst duration and available memory. Sustained overload needs more ingestion and database capacity. Devices requiring end-to-end delivery should persist samples and retry with the original message ID until the device API confirms acceptance or permanent rejection.

If several ingestors reconnect together, check EMQX logs for `check_oom_shutdown` and `mailbox_overflow` by client ID even when queue drops are zero. The connection process mailbox (`force_shutdown.max_mailbox_size`) and the session queue (`mqtt.max_mqueue_len`) have separate limits. Compare the logged `value` and `max`, reconcile missing message IDs, and check ingestion throughput, PostgreSQL waits and broker resource usage. Use `CAPACITY_MAILBOX` in the [local load test](load-testing.md#全链路压测) to compare mailbox limits under the same load. The production manifest caps each Core node at 1 GiB and each Replicant node at 2 GiB. Verify memory headroom with representative payloads before increasing the mailbox limit. Keep overload protection enabled.

Per-device subtables use the original millisecond timestamp and message ID as a composite primary key. Distinct messages sampled in the same millisecond remain separate, and replaying a stored message preserves its row. The worker verifies the key at startup. Provision a fresh time-series database for a new deployment. Plan numeric columns, retention and high-availability capacity for the workload.

Core wakes a local dispatcher after committing a command. Idle lanes share a single claim check per second. Database leases also cover restarts and recovery on other replicas.

Worker readiness checks PostgreSQL and MQTT subscriptions. Inspect `iot_worker_component_up` by `component`. The `mqtt` series tracks subscription readiness. The `kafka_telemetry` and `kafka_command` series track running consumer loops. Check lag and `iot_kafka_setup_issue` to verify progress. The `tdengine_schema` series tracks schema initialization. The `tdengine_write` series reports the latest write outcome and has no sample before the first attempt.

[Offset sampling failure](../monitoring/grafana/alerts/kafka-sample.json) and [broker unreachable](../monitoring/grafana/alerts/kafka-broker.json) fire after two minutes of failure on any Worker or topic. Compare the instance and topic labels to distinguish missing metadata from failed offset reads.

[Repeated fetch failures](../monitoring/grafana/alerts/kafka-fetch.json) requires at least five consecutive failures and a counter change in the last two minutes, sustained for two minutes. [Stalled consumption](../monitoring/grafana/alerts/kafka-stalled.json) checks telemetry and commands separately by `kind`. It fires when a backlog with no successful fetch on any replica in the last minute persists for five minutes. Idle topics alone do not trigger it.

[Partition commit stalls](../monitoring/grafana/alerts/kafka-partition-stalled.json) tracks each backlogged partition separately, even when another replica keeps fetching. It fires when the committed offset has remained unchanged for over five minutes and the condition persists for one minute. Use panel 33 to identify the consumer group, topic and partition. An offset change, drained backlog, failed sample or Worker restart resets that observer’s timer. Check the sampling alerts for gaps.

When compensation encounters a permanent rejection, `iot_device_worker_total{kind="telemetry_compensate_batch",result="split"}` counts each batch split. Use it to track extra work. One rejected row can cause several splits.

Use the IoT Pipeline dashboard to compare Workers. `iot_kafka_broker_reachable` indicates a metadata response to the latest lag probe. Interpret lag only when `iot_kafka_lag_sample_up=1`. A successful fetch resets `iot_kafka_consecutive_fetch_errors`. The `iot_kafka_last_fetch_timestamp_seconds` gauge starts at zero and remains unchanged while a topic is idle.

Compare the `pg_acquire_command_ack`, `pg_acquire_command_admission`, `pg_acquire_receipt` and `pg_acquire_compensation` stages of `iot_pipeline_duration_seconds`. These include shared pool waits, connection creation and validation. Row locks affect the subsequent SQL.

For live batches, group `iot_device_worker_total` by `result`. Divide the rate for `kind="telemetry_batch_rows"` by the rate for `kind="telemetry_batch"` to get mean batch size. A `hit` means the batch write succeeded. Check confirmation failures separately under `mark_error`. When every row has a durable PostgreSQL receipt, a transient TDengine outage yields `deferred`. Kafka offsets can advance while compensation finishes the pending writes. After a bulk read error, a receipt miss or a permanent rejection requiring isolation, `kind="telemetry_receipt",result="reread"` counts individual read attempts. The `telemetry_receipt` and `telemetry_complete` stages of `iot_pipeline_duration_seconds_count` count operations, each of which can run multiple SQL statements.

Compensation batches writes by payload size and measurement count and confirms successful batches together. Permanent rejections trigger bisection to isolate bad rows. On transient failure, attempted batches remain leased. Workers release only untouched batches whose leases have not changed. `iot_backlog_records{queue="tdengine_leased"}` is a subset of pending rows. Its `iot_backlog_oldest_seconds` measures age since receipt.

Workers lease bounded pages of pending rows. An unfinished page becomes available to other replicas when its lease expires. Group `iot_device_worker_total{kind="telemetry_compensate"}` by `result` to distinguish permanent write rejections, transient write errors, scan errors and completion-marker errors. Counters measure attempts. Run this query on the business database to measure the distinct pending rows eligible for compensation and the age of the oldest. Repeat after service recovery to track drain time.

```sql
SELECT count(*) AS pending_rows, now() - min(received_at) AS oldest_age
FROM telemetry_records
WHERE NOT tdengine_written AND tdengine_rejection IS NULL AND received_at <= now() - interval '2 minutes';
```

`iot-tdengine-rejected` checks quarantined receipts, including compensation failures without a Kafka dead letter. In `psql` on the business database, select the oldest 100 records for a tenant.

```sql
\set tenant demo
SELECT device_id, msg_id, received_at, tdengine_rejection, tdengine_dlq_sent
FROM telemetry_records
WHERE tenant_id = :'tenant' AND tdengine_rejection IS NOT NULL
ORDER BY received_at, id
LIMIT 100;
```

Workers exclude permanently rejected records from automatic retries and report them in `iot_backlog_records{queue="tdengine_rejected"}`. Check `tdengine_rejection` for `invalid_field` or `timestamp_range`. Redelivery of a quarantined record retries only an outstanding dead letter. A crash between the Kafka acknowledgement and the PostgreSQL marker can still produce duplicate Kafka records. Within a single scan the console groups quarantines by tenant, device, message ID and rejection reason. External consumers can deduplicate by `eventId`. Publish counters still include retries. After fixing the cause, set `tdengine_rejection=NULL` and `tdengine_dlq_sent=false` together only for the affected `tenant_id`, `device_id` and `msg_id`. Verify `tdengine_written` after the next scan.

`telemetry_records` is partitioned by UTC receipt month. `telemetry_receipts` deduplicates messages and `telemetry_minutes` supports the rolling overview. Initialization precreates three months ahead. The production profile enables a separate `telemetry-partitions` CronJob. It runs `telemetry-partitions` daily at 01:20 UTC. Before deploying, create `partitions.existingSecret` (default `iot-partitions`) with only a `POSTGRES_DSN` authorized to create partitions. This job requires no S3 access and never deletes data. If an external scheduler manages partitions, set `partitions.enabled=false` and run `SELECT prepare_telemetry_months();` at least monthly. Rows outside prepared months land in the default partition. Occupied ranges stay there after a missed maintenance window.

Core samples storage every 30 seconds. Check `iot_telemetry_storage_sample_up=1` first. Default partition counts saturate at 10,001 records. Grafana alerts after five minutes of partition overflow, a failed archive run, eligible samples overdue by more than one hour, or net hourly growth above 10 GiB across raw, receipt and model rejection tables. Tune the growth threshold to the disk budget. Suspended jobs suppress archive failure and overdue signals. Monitor both CronJobs separately because a terminated process or an unavailable database can prevent recording a run result.

### Activating telemetry archives

The local defaults omit the job. The production and regional overlays create the `telemetry-archive` CronJob with `archive.enabled=true` and `archive.suspend=true`. Suspending uploads and eviction leaves partition maintenance running. To keep an existing job running, explicitly set `archive.suspend=false` in the environment overlay before deployment.

Provision a private bucket and set `archive.bucket` (`S3_ARCHIVE_BUCKET`). Use a different bucket for `ota.bucket` (`S3_FIRMWARE_BUCKET`). The archive catalog stores object keys. Copy and verify existing objects under the same keys before changing buckets and point the restore tool at the correct bucket. Supply `POSTGRES_DSN`, `S3_ENDPOINT` and `S3_REGION` via `archive.existingSecret`. Only for `archive.auth=static`, add `S3_ACCESS_KEY`, `S3_SECRET_KEY` and, for temporary credentials, `S3_SESSION_TOKEN`. The job needs archive DML privileges (including `telemetry_archive_coverage`, `telemetry_archive_status` and `telemetry_archive_failures`), conditional object creation and read access. Deny overwrite and deletion. Set bucket lifecycle to the recovery horizon. The default schedule runs every 15 minutes with up to 1,200 batches. Each batch covers one tenant and UTC receipt day, up to 10,000 samples and roughly 32 MiB of uncompressed JSONL. For S bytes per record, the scheduling ceiling is approximately `1200 × min(10000, floor(33554432 / S)) / 900` samples/s. At 8 or 16 KiB this gives about 5,461 or 2,731 samples/s. At 2,500 samples/s with 8 KiB records, budget at least 550 full batches or 1,099 for double capacity. Actual capacity depends on batch fill, object transfer, verification and job duration. Overlapping runs are forbidden, so a long job can miss a scheduled start.

Scheduled and manual archive jobs share a four-minute database lease. Each run has its own generation and renews before each batch and before cleanup. A competing job exits with `archive already leased` without changing the result. Only the current lease owner can publish the final status. A failed pending-tenant query or flow refresh stops maintenance before cleanup. Known deferred tenants allow maintenance to proceed. Each batch has a three-minute deadline. Compression, upload and read-back run outside database transactions. The final transaction checks the lease generation, source row versions and receipt count. A crash after upload can leave an uncatalogued object. Retry after lease expiry. Manual exports preserve the source and use the same JSONL fields as automatic archives, including `measurements`. Cleanup handles minute aggregates, receipts and rejections in separate batches of at most 10,000 rows each.

An exact replay after receipt expiry can reuse an object key. The job reads the object back from S3, then checks the PostgreSQL catalog. Only when both checks pass does it remove the replayed rows and count the object just once. Both failure paths retain the raw rows.

- **S3 readback failure.** A read error or a size or SHA-256 mismatch (`stored object checksum or size mismatch`) stops the entire run without increasing the tenant’s failure count. Check the bucket, object key and stored bytes before retrying.
- **Catalog conflict.** If the verified object and batch disagree with the catalog on SHA-256, byte length, sample count or time range (`archive manifest mismatch`), the job rolls back the batch. Once it records the tenant’s retry in `telemetry_archive_failures`, other tenants can use the remaining batch budget. Check the matching `tenant_id` and `object_key` in `telemetry_archives`.

With pacing disabled, the job can read one page ahead for the same tenant and UTC day while compressing and uploading a page that reached the 32 MiB JSONL byte budget. Upload, read-back verification and commit remain serial. The next batch rechecks the lease and oldest eligible row. A failed speculative read or a changed queue head triggers a fresh read. In the batch log, `prefetched=true` indicates a cache hit and `read` counts foreground reads and time blocked on prefetch.

If archiving slows live writes, set `archive.mibPerSecond` (CLI `-ship -mib-per-second=N`). Zero disables pacing by default. A positive integer sets the interval between batch starts based on uncompressed JSONL MiB/s. The first batch starts immediately and each batch can still cause an I/O spike. Processing time counts toward the interval. Any remaining wait holds no database transaction and consumes none of the next batch’s timeout. Per-batch throughput excludes that wait.

Allow headroom above the incoming volume of data due for archival. Check `archive.batches` against the one-hour job deadline. For example, 1,200 full 32 MiB batches at 8 MiB/s would take about 80 minutes. Reduce the batch count or raise the rate and check both daily net growth and the age of the oldest overdue sample.

Grafana shows average throughput over the past hour and the latest job’s rolling daily change. For completed minutes, `iot_telemetry_archive_net_due_24h` subtracts verified evictions from samples passing the raw retention age, including unresolved writes. If this stays positive and overdue age increases, inspect `iot_telemetry_archive_batch_seconds` and batch sizes in job logs. Check freshness after failed or suspended runs.

If ingestion slows during archival, correlate checkpoint logs, WAL sync time, data file I/O and host swap activity. Reserve memory for connections, maintenance and the file cache. Budget memory and disk bandwidth separately for co-located database and object storage services. Test realistic retention and payloads across several checkpoints before tuning production.

Automatic archival compresses up to 32 MiB of JSONL per page in memory, including newlines. Allow for two uncompressed pages during prefetch, one compressed object and runtime overhead. The job uploads and reads back the object before it deletes the original rows and updates receipts in a single transaction.

When archival falls behind, compare the four durations in each successful batch log. `read` covers the database read and JSONL preparation, `encode` includes in-memory compression and hashing, `object` covers upload and verification, and `finalize` measures the database transaction that removes verified rows and updates receipts. The batch total also includes lease renewal. Time spent pacing between batches is separate.

The last nonempty batch exposes `iot_telemetry_archive_batch_samples`, `iot_telemetry_archive_batch_bytes` (uncompressed) and `iot_telemetry_archive_batch_seconds`. Divide bytes by samples or seconds to estimate average size or processing throughput. Estimate drain time by dividing pending rows by the positive difference between sustained eviction and newly eligible rates. Monitor `iot_telemetry_archive_failed_tenants`, `iot_telemetry_storage_bytes{store="coverage"}` and `iot_database_snapshot_duration_seconds` for failed tenants, coverage growth and per-replica sampling costs.

Alerts and diagnostics select the newest successful storage snapshot within 120 seconds. Failed or stale sampling for five minutes triggers `iot-storage-sample`. No valid snapshot across all replicas also triggers `iot-storage-unavailable`. Check database and scrape health before interpreting archive status.

The dashboard shows the last verified batch’s uncompressed bytes per second, mean JSONL record size and tenants awaiting retry. It divides the oldest overdue age by its rate of decline over the last hour to estimate drain time. This requires positive overdue age now and an hour ago, a falling trend and no failures. Gaps, tenant changes and traffic shifts can invalidate the estimate. Archives use fast gzip compression. Check actual storage bandwidth and the [concurrent benchmark](load-testing.md#归档与写入并发) for large records.

Retention uses fixed 24-hour days. Only explicit tenant data errors enter `telemetry_archive_failures`. Check `tenant_id`, `attempts`, `failed_at` and `retry_at` alongside job logs. Retry delays are 15, 30, then 60 minutes, capped at 60. Other tenants can use the remaining batches. Failed batches consume budget and unresolved failures fail the job. Successful archival clears the tenant entry. Cancellation, batch timeouts, disk, object storage, database commit or lease failures stop the run without increasing tenant failure counts.

`iot_telemetry_archive_last_finished_timestamp_seconds` includes failed runs. `iot_telemetry_archive_last_success_timestamp_seconds` records full success, including empty runs. Zero means no result yet. The `iot-archive-stale` warning fires when an enabled job has never finished or its age exceeds `archive.staleAfterSeconds` (default 4,500 seconds) for 30 minutes. Suspension disables this warning. Allow for the schedule and maximum runtime when tuning the threshold.

`-ship` removes verified online payloads. Defaults retain raw data for 30 days and receipt IDs for 90 days from receipt. Keep IDs through the maximum offline and replay windows. Older messages can be accepted again after expiry. Pending, leased and quarantined rows stay online. Each upload is read back and checked for size and SHA-256 before one transaction catalogs the object, marks receipts and removes the exact exported rows. Retries can reuse identical objects. PostgreSQL fallback checks coverage for the requested tenant, device and clock. The first and last archived sample times per UTC day survive receipt expiry. A query overlapping this span fails conservatively to avoid partial results. Receipt-time coverage excludes backfills for live alarm analysis.

Model rejections stay in `telemetry_rejections` outside the accepted telemetry archive. Grant the job SELECT, UPDATE and DELETE on this table. Running `-ship` clears rejected payloads older than `rawDays` and retains IDs and reasons until `receiptDays` for device acknowledgements. Suspending the job also pauses cleanup. Monitor table and index size with `iot_telemetry_storage_bytes{store="rejections"}`. PostgreSQL can reuse freed space before disk usage drops.

First use an isolated database and test bucket with completed records older than the raw retention window. Set `OBJECT_KEY` from the archive catalog after shipping. Check message IDs, measurements and row counts in the restored file and verify that pending samples remain online. Set `archive.rawDays` (minimum 7) and `archive.receiptDays` (greater than raw days) for the actual offline and replay horizon. Once verified, set `archive.suspend=false` in the environment overlay, redeploy and check the first run and catalog.

```sh
go run ./cmd/telemetry-archive -ship -raw-days=30 -receipt-days=90 -batches=1
go run ./cmd/telemetry-archive -restore "$OBJECT_KEY" -tenant demo -out ./restored.jsonl.gz
```

Copy the object key from the fleet archive tab. Restore verifies the file without inserting it into production. The pipeline dashboard tracks raw, receipt and archived bytes plus the last archive time.

For manual exports of online payloads, select closed UTC days per tenant with a read-only `POSTGRES_DSN`. The export covers `received_at` from the inclusive start to the exclusive end, at most 31 days. It writes one JSON line per completed receipt without overwriting files or deleting online data.

```sh
go run ./cmd/telemetry-archive -tenant demo \
  -from 2026-12-01T00:00:00Z -to 2026-12-02T00:00:00Z \
  -out demo-20261201.jsonl.gz
gzip -t demo-20261201.jsonl.gz
gzip -dc demo-20261201.jsonl.gz | wc -l
shasum -a 256 demo-20261201.jsonl.gz
```

Compare the line count with `exported` and the compressed file digest with `sha256`. The `skipped` count includes pending and quarantined rows. After compensation or late arrivals, export the window to a new file and reconcile by tenant, device and message ID. Test restores in isolation and sample the timestamps and readings. Maintain full database backups for inventory, alarms and deduplication state.

Tenant overviews use PostgreSQL minute counts and receipts at hour boundaries. Measurement queries prefer TDengine. During a backlog or query failure, PostgreSQL can serve only windows fully covered by online payloads. Exercise both paths. Size the dataset for the target device count, sampling rate and retention. Run sustained writes alongside concurrent overviews, long-range charts and CSV exports. Compare achieved write throughput, each P95 and table/index growth with the 2.16-million-row baseline and the deployment targets. [Mixed-load benchmark](../CONTRIBUTING.md#console-and-database-regression-tests)

For `command.ack` replay, set `POSTGRES_DSN` to a role that can read and write commands and results. MQTT ACK consumers confirm

valid ACKs only after PostgreSQL or DLQ persistence; simultaneous failures leave
them unacknowledged and fail the worker. Configure EMQX session/shared-delivery
policy for redelivery after disconnect or replacement; application manual ACK
alone does not supply broker persistence.

### Command, acknowledgement and event retention

Telemetry archive jobs leave commands intact. Set each tenant's minimum online retention to the longest of the query, audit, idempotency retry and offline device replay windows. Sample the following sizes daily. Multiply peak daily growth by retained days and reserve extra space for WAL, index maintenance and backups.

```sql
SELECT relname, n_live_tup, pg_total_relation_size(relid) AS bytes
FROM pg_stat_user_tables
WHERE relname IN ('commands', 'command_ack', 'command_events')
ORDER BY relname;
```

Consider only terminal states (`acked`, `failed`, `timeout`, `expired`). Age each group from the latest command update, ACK or event. Exclude leased commands, pending notifications, references from OTA targets and audit holds. Archive all three tables together by tenant, UTC date and command ID. Reconcile counts and checksums and test a restore in an isolated database.

Deletion remains manual. Deleting a command cascades to ACKs and events and releases its idempotency key. Lock each candidate and recheck eligibility in the transaction before cleanup. Ensure old keys and late ACKs can no longer be replayed. Retain independent deduplication and receipt indexes first if replay has no finite horizon.

## Operations agent

Build the current application image with `make image`. Push to a registry accessible to the cluster and set `images.app`. The agent has a separate ClusterIP service on port 8084. The four business deployments can operate independently.

1. Generate separate operator and command-reader credentials for each tenant. Add `MANAGEMENT_COMMAND_READ_TOKENS` with value `{"<read-token>":"factory"}` to the management-api runtime Secret and roll management-api. The local deployment script accepts `IOT_MANAGEMENT_COMMAND_READ_TOKENS`. A reader can only GET an individual command in its tenant.
2. Create a dedicated Secret named `iot-ops-agent` in the release namespace. Set `OPS_TENANTS` to `{"factory":{"operatorToken":"<operator-token>","managementToken":"<read-token>"}}`. For authenticated models, place `LANGUAGE_MODEL_KEY` in the shared Secret named by `languageModel.existingSecret`. For a model without authentication, omit that setting. Roll the consuming Deployments after rotating credentials.
3. Merge these values into the release configuration. Use addresses reachable from the pods. The model URL is the base of a Chat Completions compatible API, typically ending in `/v1`. The Prometheus, Tempo and model integrations can each be enabled independently.

```yaml
alertAssistant:
  enabled: true
  existingSecret: iot-ops-agent
  prometheusURL: http://prometheus.observability:9090
  tempoURL: http://tempo.observability:3200
languageModel:
  url: http://inference.models:8000/v1
  name: your-installed-model
  existingSecret: iot-language-model  # optional
tracing:
  batcher: otlpgrpc
  endpoint: tempo.observability:4317
  sampler: 0.1
```

Deploy with the existing release values, or run `IOT_VALUES_FILE=/path/to/ops-values.yaml scripts/helm-deploy-local.sh` locally. Roll the business pods after a tracing configuration change. Use sampler 1 temporarily for verification. Export and indexing take time; persisted status is available even when trace search is empty. Grafana can use the same query URL as a Tempo data source. The local Compose profile `tracing` has one Tempo instance with 24-hour retention. When reaching it from pods, choose a routable address on a trusted network and set `TEMPO_BIND_IP` explicitly if necessary.

The model receives the operator’s question as written, the verified finding, stage evidence and scrape health. Keep credentials out of questions. Model output is advisory. The agent disables Kubernetes service account token mounting. Use internal TLS or a service mesh for credential-bearing traffic, and trusted internal endpoints or an authenticating internal proxy for Prometheus and Tempo.

## Automatic Grafana alert analysis

Platform operators can open reports and ask follow-up questions from the console sidebar. Configure the dedicated console credential and account permission as described in [console setup](console.md). A console-only deployment can omit both external destinations.

Alert chat uses Chat Completions JSON object output to select from a fixed set of tools. The gateway authorizes lookups against the signed-in user’s tenant grants. Changing an MQTT sampling interval also requires `shadow:update` and a separate confirmation. The gateway sends the versioned update to Core. The Agent retains its read-only credentials. For scoped pod logs enable `console.podLogs=true`. The namespaced gateway role can list pods and read pod logs. Single-record replay uses `console_dlq_replays`. Allow the gateway to read the DLQ and produce to the configured business topics. Model-defined device commands require `command:send` and replay requires `dlq:replay`. Both require explicit confirmation. [Console workflow](console.md#ai-告警助手)

Grafana delivers the original alert to the integrations in the selected contact point. A contact point can combine DingTalk, WeCom, email, Slack, Microsoft Teams and webhooks. Configure SMTP for email on self-hosted Grafana. Add a webhook to the same contact point to send supported alerts to the Agent. The resulting report is available in the console or through DingTalk and/or an HTTPS notification gateway. [Grafana contact points](https://grafana.com/docs/grafana/latest/alerting/configure-notifications/manage-contact-points/)

1. Specify `iot.agent_role` during [database initialization](#production-overlay-and-database-releases) to grant the Agent SELECT, INSERT, UPDATE and DELETE on `ops_alert_jobs`.
2. Add `OPS_ALERT_DSN` and `OPS_GRAFANA_TOKEN` (dedicated bearer credential) to the agent Secret. Set `OPS_DINGTALK_URL` to the complete robot webhook URL to enable DingTalk reports. Add `OPS_DINGTALK_SECRET` for a signed robot. If keyword filtering is active, allow “IoT 告警补充分析”. For a notification gateway, set `OPS_REPORT_WEBHOOK_URL` to its HTTPS endpoint and optionally set `OPS_REPORT_WEBHOOK_TOKEN` to a dedicated bearer credential. Both destinations can be enabled together. Roll the agent after rotating credentials.
3. Enable `alertAssistant.enabled` and `alertAssistant.alerts.enabled`, configure `alertAssistant.prometheusURL`, and optionally configure Tempo and a model. An alert-only deployment can omit `OPS_TENANTS`.
4. Add a Webhook integration to the existing Grafana contact point. Keep the existing notification integrations. Use POST, the default Grafana payload, Bearer authentication, and send resolved notifications. In-cluster URL: `http://ops-agent.iot.svc:8084/api/v1/webhooks/grafana`. For local Compose, run `COMPOSE_PROFILES=ops-alerts scripts/port-forward-local-monitoring.py` with the deployment context. The [contact point example](../monitoring/grafana/notifications/ops-agent-contact.json) uses its internal address. Set the example’s `name` to the contact point used by the alert rule and supply `settings.authorization_credentials` securely. Use TLS across trust boundaries. Set Max Alerts to zero and group alerts into batches of at most 128.
5. Exercise the shipped healthz QPS rule with test traffic. Verify the direct notification and a separately labeled supplement. A generic Grafana TestAlert is ignored. The shipped rule UIDs are recognized via `rule_uid`; existing rules with their original titles also work.

The agent queries point-in-time backlog counts or ages, five-minute rates for API and dead-letter events, and up to five sampled error traces for the service at firing or recovery time. Missing observations remain distinct from a measured zero. Each replica shares the durable queue. Events are deduplicated by rule, fingerprint, start time and status for seven days after completion. The AI Alert Assistant lists each report’s delivery status and shows outstanding destinations in the conversation. The queue records the enabled destinations at intake. Each event allows six claims, including interrupted leases. Retries reuse the saved report and skip acknowledged channels. When the last lease expires, unconfirmed work sets `delivery_unknown` and no further sends occur. Reconcile by event ID before contacting the destination again. An accepted message whose acknowledgement was lost may be delivered again. Inspect `finished_at IS NOT NULL AND cardinality(pending_channels) > 0` for exhausted jobs.

### Report webhook

The Agent posts JSON to the configured URL. Any HTTP 2xx response acknowledges delivery, including an empty 204. Redirects are not followed. Deduplicate on `eventId` before forwarding. Firing and resolution have distinct IDs. The optional `stage` is omitted when unknown. The `analysis` field contains the saved evidence and any model advice.

```json
{
  "eventId": "524cbec543571c34bef7d7a93865fbb2cd79e18348319296fca60ef3f03d0ed5",
  "alert": {
    "rule": "iot-dlq-writes",
    "service": "device-worker",
    "stage": "telemetry.decode",
    "status": "firing",
    "at": "2026-12-01T02:00:00Z"
  },
  "summary": "DLQ 正在产生死信",
  "analysis": "IoT 告警补充分析 · 触发\n…"
}
```

To verify delivery, fire a supported rule and let it resolve. The gateway should receive distinct `eventId` values for `firing` and `resolved`. If the gateway briefly returns 503, its retry should carry the same ID and report body. A DingTalk delivery that already succeeded is skipped.
