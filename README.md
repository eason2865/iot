# IoT Platform

English | [简体中文](README.zh-CN.md)

IoT Platform is an open-source, multi-tenant platform for connecting field devices and operating them from one console. It brings device registration, telemetry, command delivery, monitoring, and incident diagnosis together behind a REST API and a Vue console.

Use it to collect readings from connected equipment, track device health, and send commands with recorded device results. Energy storage and virtual power plants are built-in examples with templates and a dedicated energy site view. Meters and other equipment can use the same device registry and telemetry pipeline.

[Platform features](#platform-features) · [Console](#console) · [Architecture](#architecture) · [Quick start](#quick-start) · [Documentation](#documentation)

## Platform features

| Capability | What it gives you |
| --- | --- |
| **Regional operation** | The console and project site support English and Simplified Chinese, with light and dark themes. Vehicle reports and forecasts follow local calendar days, including daylight saving changes. The [regional deployment profile](docs/production-deployment.md#regional-deployment) covers managed Kafka and S3 workload identities. |
| **Tenant isolation and access control** | MQTT devices authenticate with individual credentials and tenant/device-scoped topic permissions. The console checks [menu and action permissions](docs/console.md#自定义角色与精细授权) for each tenant. The persistent directory supports reusable roles, account management and audit history. |
| **MQTT and industrial edge collection** | MQTT devices connect through EMQX. A read-only Modbus TCP collector maps registers to measurements, keeps sampling with cached configuration during outages, and replays its disk-backed queue after reconnection. |
| **Reliable telemetry processing** | A durable inbox and Kafka decouple ingestion from processing. The worker retries unfinished time-series writes, and failed messages can be inspected and selectively replayed from a dead-letter topic. Backfilled samples retain their event time and stay out of live state and alert evaluation. |
| **Commands with recorded results** | Set a dispatch deadline and retry creation with an idempotency key. The console distinguishes delivery failure, device execution failure, expiry and timeout. Late device results appear alongside the original terminal state. |
| **Observable services and AI-assisted diagnosis** | Prometheus metrics, Grafana dashboards and alerts, and sampled OpenTelemetry traces provide evidence for troubleshooting. The optional read-only Ops Agent diagnoses commands and analyzes supported Grafana alerts. Alert conversations bring together scoped pod logs, dead-letter records, command status and device shadows. After operator confirmation, the management gateway checks the relevant tenant permission before issuing a model-defined MQTT command, changing the sampling interval or replaying one dead letter. |
| **Versioned product models** | Tenants can publish numeric measurements, units, valid ranges, and device commands with typed parameters. Modeled devices share history, CSV exports, and threshold and offline alarms. Native MQTT devices also support a reporting-interval shadow. |
| **Built-in energy examples** | Storage and virtual power plant templates include an energy site view that aggregates power, available energy, and dispatch capacity. |

Register a device with the built-in `connected-vehicle` model to review daily mileage, speed, battery or fuel levels and alarms. Enter the next trip distance to estimate the remaining battery charge. The vehicle assistant uses the shared language model to answer questions about the readings and estimate. [Vehicle report and questions](docs/api-contract.md#vehicle-report-and-questions)

Product models can enable signed firmware updates with hardware matching, staged rollout and failure thresholds. The built-in vehicle and energy-storage models enable OTA by default. [OTA operations](docs/ota.md) Local SeaweedFS stores firmware and telemetry archives in separate S3 buckets. [Start the firmware repository](docs/local-development.md#local-firmware-repository)

## Console

Every console account requires a unique email address. Sign in with a local account or [OIDC single sign-on](docs/console.md#oidc-统一登录). The gateway matches the email verified by your identity provider. With a persistent directory, it creates an account when the address is new.

The console at `/console/` combines a tenant overview, device details, command diagnostics, service monitoring, and the AI Alert Assistant. The personnel and audit pages are available to authorized operators when persistent access management is enabled.

![Tenant workspace showing device totals, telemetry trends, recent commands, and service health](docs/images/console/overview.webp)

[See console screens and permissions](docs/console.md#控制台截图) · [View alert conversations](docs/console.md#ai-告警助手会话)

## Architecture

![IoT Platform service architecture showing field devices, application deployments, middleware, data stores, and observability](docs/images/architecture.svg)

- **Management and device control.** `management-api` serves the Vue console and REST API over Kratos v3 HTTP. It calls `iot-core` over Kratos gRPC for tenant and device operations and command creation.
- **Device data plane.** `telemetry-ingestor` accepts MQTT telemetry from EMQX. `device-worker` consumes Kafka events, writes the TDengine projection, and handles MQTT commands and acknowledgements. PostgreSQL partitions raw telemetry by receipt month and keeps deduplication receipts and minute counters. Core reads model measurements from TDengine for charts, CSV, forecasts and vehicle reports. Optional S3 archiving verifies each object before eviction.
- **Device acknowledgements.** The Worker sends `ack-receipt` via EMQX only after recording the execution result in PostgreSQL. Devices retain and retry results until that receipt arrives. An MQTT PUBACK or a dead-letter record cannot replace it.
- **Firmware delivery.** The console requests a presigned URL from the gateway and uploads directly to S3. The gateway reads back the object to check size and SHA-256. Core verifies the manifest signature and stores metadata. Devices download over HTTPS, optionally through a CDN.
- **Operations.** The optional `ops-agent` reads command state through the gateway and queries Prometheus and Tempo for evidence. It can use a self-hosted or cloud model through a Chat Completions-compatible endpoint.

The [Helm chart](charts/iot) deploys the application services. EMQX, Kafka, PostgreSQL, TDengine, and the observability stack are managed separately. The Modbus collector runs at the device site.

Business services, the console and the alert queue use one PostgreSQL database with separate runtime roles. Local Compose runs [the schema](db/init.sql) on first startup.

See [code dependencies](CONTEXT.md#code-dependencies) for the boundaries inside the services.

### Runtime flows

![Telemetry, commands, console diagnostics, platform alerts, report delivery and tenant device alarms](docs/images/platform-flows.svg)

| What you want to receive | Sender | Where to configure delivery |
| --- | --- | --- |
| A platform alert, such as sustained management API 5xx responses | Grafana sends firing and resolved notifications to operators | [Grafana contact point](docs/production-deployment.md#automatic-grafana-alert-analysis) for DingTalk, WeCom, email, Slack, Teams or a webhook |
| An analysis report with metrics and sampled error traces for that alert | The Agent saves the report for the console and can deliver it to both DingTalk and an HTTPS gateway | [Agent report delivery](docs/production-deployment.md#report-webhook). Configure downstream destinations such as Feishu in the receiving gateway |
| A device alarm, such as a vehicle exceeding its speed threshold or going offline | The worker sends events when an alarm opens, recovers, or closes because the device was retired or the rule was replaced. Users with `webhook:retry` can requeue exhausted deliveries from the console with the original event ID. | [Device alarm webhook](docs/console.md#业务告警和-webhook) using signed HTTPS requests |

### Command delivery and acknowledgement

![Command creation, dispatch, device acknowledgement, timeout and diagnosis](docs/images/command-cycle.svg)

## Quick start

For a local environment, follow the [local deployment guide](docs/local-development.md) to start the Docker dependencies, install EMQX and the application chart, and open the gateway. The guide also covers console accounts, Grafana and the traffic simulator.

| Try | Entry point |
| --- | --- |
| Verify the gateway | `curl -fsS http://127.0.0.1:18080/readyz` |
| Open the console | `http://127.0.0.1:18080/console/` after configuring a personnel account |
| Generate sample telemetry and commands | Start `demo` as described in the [local guide](docs/local-development.md#monitoring-and-demo) |
| [Load testing (Chinese)](docs/load-testing.md) | MQTT load, reconnects, PostgreSQL benchmarks and the latest 10,000-device results |
| Verify the end-to-end flow | Follow the [end-to-end checks](docs/local-development.md#end-to-end-verification) for telemetry, command acknowledgements and recovery |
| Run checks | Use `make test` for fast feedback, `make test-all` for the full local suite and `make test-report` for the last result. [Test targets](docs/local-development.md#end-to-end-verification) |

## Documentation

| Guide | Contents |
| --- | --- |
| [Local development](docs/local-development.md) | Docker Desktop and Helm setup, demo traffic, Grafana, and dead-letter replay |
| [Production deployment](docs/production-deployment.md) | Service topology, TLS, external dependencies, database initialization, and Ops Agent setup |
| [Console](docs/console.md) | Accounts and roles, screenshots, command diagnosis, and the fleet workspace |
| [Management API contract](docs/api-contract.md) | REST resources, telemetry, command results, and device access configuration |
| [MQTT message schema](docs/mqtt-envelope.schema.json) · [gRPC contracts](proto/core/v1/) | Device envelope and service interfaces |
| [Modbus edge collector](docs/modbus-edge.md) · [EMQX deployment](deploy/emqx/README.md) | Field collection, offline replay, and broker provisioning |

## Repository layout

| Path | Contents |
| --- | --- |
| [cmd/](cmd/) · [internal/](internal/) | Go service entry points, edge collector, simulator, maintenance tools, and their implementations |
| [web/](web/) | Vue console source, built into the management gateway |
| [db/](db/) · [proto/](proto/) | PostgreSQL schema and gRPC contracts |
| [charts/](charts/) · [deploy/](deploy/) · [monitoring/](monitoring/) | Helm chart, deployment assets, and monitoring configuration |

See [Contributing](CONTRIBUTING.md) for development and commit conventions, [Security](SECURITY.md) for vulnerability reporting, and [release tags](https://github.com/eason2865/iot/tags) for published versions. Licensed under [Apache 2.0](LICENSE).

[Measurement forecasts, storage planning, and optional model APIs](docs/measurement-insights.md)
