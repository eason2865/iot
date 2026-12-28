# Local development and deployment

English | [简体中文](local-development.zh-CN.md) · [Project README](../README.md)

This setup uses Docker Desktop with kind-based Kubernetes. Docker Compose runs PostgreSQL, Kafka and TDengine, plus optional monitoring and a simulator. Kubernetes runs EMQX and the application chart. Run commands from the repository root in a local development context.

## Start the dependencies and application

The application expects a database initialized from the current SQL. Set `IOT_POSTGRES_DSN` to an empty application database when deploying alongside an older local environment. The local preflight and PostgreSQL init containers use the host and port in the configured DSN. Run `scripts/helm-deploy-local.sh --template` to inspect the rendered manifests before deploying.

Local Compose starts PostgreSQL 19 with a separate `iot-postgres-19-data` volume mounted at `/var/lib/postgresql`. Existing PostgreSQL 16 volumes are left untouched. To keep existing records, back up the old database, initialize the current schema on a separate volume and import only compatible fields. Restart and verify tenants, devices, accounts and role grants before switching.

Install Docker Desktop with Kubernetes enabled, Docker Compose, kubectl, Helm, Python 3, and the project's [Go toolchain](../go.mod), Node.js 26 and pnpm 12.30.1. The image targets the host CPU by default. Use `make image GOARCH=amd64` or `make image GOARCH=arm64` to target a different CPU. The Compose file expects an external `kind` Docker network and advertises Kafka at `192.168.65.254:29092` for Kubernetes and `localhost:9092` for host clients. If your cluster uses a different Docker gateway, update both the Kafka advertised listener and the deploy script's `DOCKER_GATEWAY_HOST`. An explicit gateway IP maps `host.docker.internal` to that IP in the preflight Pod and the four application Deployments. For a DNS gateway, use its resolvable hostname in the DSN.

Local Kafka stores data in the `iot-kafka-kraft-data` volume. This starts a fresh broker. The former `iot-kafka-data` volume stays untouched. For an existing environment, drain pending work and export any required topics and consumer offsets before switching.

1. Start the data services and build the application image.

   ```sh
   docker compose -f monitoring/docker-compose.yml up -d --wait postgres kafka tdengine
   make image
   ```

   `make image` tags the build with the chart’s application version and with `iot-app:local` for the Compose simulator. Set `APP_IMAGE` to use a different image in Compose or the Helm deployment script.

2. Install EMQX and deploy the application on a fresh cluster. The script checks the Operator manifest digest, waits for the CRD and controller, sets the callback credentials and starts a single broker. Omit `--with-emqx` if the broker is already available. See the [EMQX guide](../deploy/emqx/README.md) for existing clusters.

   ```sh
   scripts/helm-deploy-local.sh --with-emqx
   scripts/port-forward-local-monitoring.py
   curl -fsS http://127.0.0.1:18080/readyz
   ```

   The deploy script checks connectivity from a Pod, prepares the image and credentials, and waits for rollout. It accepts an overlay through `IOT_VALUES_FILE`. Local defaults enable gRPC mTLS and PostgreSQL schema initialization. For a deployment with separate database roles, follow the [production database instructions](production-deployment.md#production-overlay-and-database-releases).

The deploy script pins the current kubectl context. Set `IOT_KUBE_CONTEXT` to select one explicitly. With Docker Desktop’s kind provisioner it imports the image into each node. For a named kind cluster, `IOT_KUBE_CONTEXT=kind-lab scripts/helm-deploy-local.sh` loads the image into cluster `lab`. Export `IOT_KUBE_CONTEXT` before running both scripts. The monitoring script uses that context and `NAMESPACE` for its forwards, ServiceAccount, and Prometheus discovery. It mounts the selected local kubeconfig only into the forwarding containers.

## Local firmware repository

Start SeaweedFS and the local HTTPS proxy. See [local S3 storage](ota.md#本地-s3-固件仓库) for credentials, test CA and endpoints.

```sh
make ota-local
```

## Console access

Prepare a personnel account and session-signing configuration under [Initial accounts and service credentials](console.md#初始账号与服务凭据). Apply it as the `iot-console` Secret using the [console deployment steps](console.md#构建和部署). Set `console.existingSecret: iot-console` in the values overlay and rerun the deploy script with `IOT_VALUES_FILE` set to that file. After rollout, open `http://127.0.0.1:18080/console/` and sign in with the configured personnel account.

For frontend work, use the Vite development server in `web/`. It proxies console API requests to the local gateway on port 18080. For a gateway running from source, run `VITE_API_TARGET=http://127.0.0.1:8080 pnpm dev` in `web/`. [Frontend build and development](console.md#构建和部署)

## Monitoring and demo

```sh
docker compose -f monitoring/docker-compose.yml up -d grafana demo
curl -fsS http://127.0.0.1:18084/healthz
```

The simulator creates tenants and devices, sends MQTT telemetry and acknowledges commands. Its defaults in [Compose](../monitoring/docker-compose.yml) create five tenants with ten devices each. Grant the console account access to a demo tenant to see the generated records. Use the same local API token and MQTT service password for the deployment script and Compose if you override their defaults. After receiving `ack-receipt`, the simulator stops retrying and retains the execution result for seven days to answer duplicate deliveries.

Prometheus at `http://127.0.0.1:9090` discovers and scrapes individual Pods through the Kubernetes API with a read-only ServiceAccount. Grafana at `http://127.0.0.1:3000` starts with local credentials `admin` / `admin` and includes the IoT overview, management API, data pipeline and core dashboards. To collect command traces in Tempo, start Tempo with `docker compose -f monitoring/docker-compose.yml --profile tracing up -d tempo`. In the Helm overlay set `tracing.batcher: otlpgrpc` and `tracing.endpoint` to a Pod-reachable OTLP gRPC address (port 4317). Compose binds Tempo to loopback by default. Use `TEMPO_BIND_IP` to publish it on a local interface reachable from the cluster, then roll out the application Pods with the overlay. [Tracing and Ops Agent setup](production-deployment.md#operations-agent)

Grafana dashboard links to alert rules start working after you import the [rule templates](../monitoring/grafana/alerts/). The examples use a contact point named `钉钉`. Set `notification_settings.receiver` to your actual contact point before importing. It can deliver to DingTalk, WeCom, email, Slack, Microsoft Teams or a webhook. With `GRAFANA_ADMIN_PASSWORD` set in the shell, import the HTTP 5xx rule as follows. Reuse the request with the other files to import the health-check rate and dead-letter rules.

```sh
curl --fail-with-body -u "admin:${GRAFANA_ADMIN_PASSWORD}" \
  -H 'Content-Type: application/json' -H 'X-Disable-Provenance: true' \
  --data-binary @monitoring/grafana/alerts/management-api-http-5xx.json \
  http://localhost:3000/api/v1/provisioning/alert-rules
```

Update an existing rule with `PUT /api/v1/provisioning/alert-rules/{uid}`. For the DingTalk webhook example, apply the [DingTalk message template](../monitoring/grafana/notifications/dingtalk.tmpl) to the `iot.dingtalk` template group before referencing it in a contact point. Keep the robot URL in Grafana. Validate the payload with `python3 scripts/test-grafana-notification-template.py -v`, which uses the template preview API. [Automatic alert analysis](production-deployment.md#automatic-grafana-alert-analysis)

## End-to-end verification

Run these targets from the repository root. Plain `go test ./...` can succeed with missing services.

| Target | Scope |
| --- | --- |
| `make test` | Runner checks and Go tests without external services |
| `make test-integration` | Isolated PostgreSQL, Kafka, TDengine and EMQX, plus authenticated Kafka, local S3 and 4 GiB firmware registration |
| `make test-e2e` | A fresh image and empty database for telemetry, command receipts, recovery, archive readback and partition maintenance |
| `make test-race` | Regular Go suite under the race detector with isolated services |
| `make test-frontend` | Rebuild the current console, then run unit tests and browser workflows |
| `make test-all` | Integration, race, E2E, formatting, domain boundaries, vet, Helm, console build, unit tests and browser workflows |
| `make test-report` | Latest run per target with revision, duration, coverage, failures and skip reasons |

The quick check requires Go, Python 3 and Make. The full run also needs Docker Compose v2, OpenSSL, Helm, Ruby, Node.js, pnpm, browser dependencies and at least 4 GiB of extra space for firmware. Use `PLAYWRIGHT_CHANNEL=chrome make test-all` with an installed Chrome. Reserve loopback ports 18333 and 18443 for S3 and 4179 for the browser. Other services use temporary ports.

Managed targets override `GOFLAGS` and clear test selection options such as `NODE_OPTIONS`. They preserve proxies, caches and browser selection. Local integration runs use disposable services. Quick, integration and race runs use Go to list runnable tests, select by package and name, then check the complete set of top-level results. Missing or unexpected cases fail the stage. A selected test or subtest that skips fails the stage. Tests scheduled elsewhere are excluded from skip counts. Stages may repeat cases, so counts are shown separately.

The frontend runner matches registered Node tests to passing results by file and name. Empty files, skipped suites, skipped tests and TODOs fail verification even with an empty reason. The runner checks this with real Node subprocesses. The full run also uses promtool to verify the Grafana Kafka queries and rendered KEDA trigger. Playwright forbids `test.only` and matches executed tests to the discovered project and test IDs.

Cleanup removes the run's containers, networks, volumes, temporary application image and certificates. Pulled dependency images and the latest summary for each target remain in the user cache. Quick checks preserve full runs. `make test-report` marks results as `STALE` after a change of commit, tag or working tree content. A revision or working tree change detected at the end of a successful run makes it `STALE` immediately. Interrupted runs report `INTERRUPTED`. Only `PASS` returns zero. Start sustained load tests separately. CI also verifies cross-platform builds and generated Protobuf files.

To use an existing isolated deployment instead, run the following commands. They create tenants, devices, commands and telemetry that remain in the test databases. From the test host, point `POSTGRES_DSN` at the deployed business database and `KAFKA_BROKERS` and `EMQX_URL` at the same brokers the services use. Set `MANAGEMENT_API_TOKEN` and `EMQX_PASSWORD` if you changed the local credentials. The compensation test writes to `iot.telemetry_v2`. For the full suite, use a dedicated TDengine instance, keep the worker's default database and table, and point the host's `TDENGINE_DSN` at `/iot` on that instance.

```sh
go build -o bin/dlq-replay ./cmd/dlq-replay
export PATH="$PWD/bin:$PATH"
export IOT_E2E_API_URL=http://127.0.0.1:18080
IOT_E2E=1 IOT_E2E_LOAD=1 go test -count=1 -v -run '^TestE2E' ./internal/acceptance ./cmd/dlq-replay
```

These tests cover device receipts and model rejections, multi-tenant traffic, TDengine backlog recovery and batch dead-letter replay. The large-payload recovery test inserts 500 samples (375 MiB of payload) into the business database. If readiness succeeds but a command POST times out or returns EOF through the local port-forward, expose the gateway via a temporary NodePort and set `IOT_E2E_API_URL` to an address reachable from the test host. If using an HTTP proxy in front of it, retry with upstream and downstream connection reuse disabled. Remove the temporary endpoint after testing.

Verify the AI Alert Assistant separately. Fire and resolve a Grafana test rule, then check the service and time window in the conversation. For a confirmed device command, match the command ID to the simulated device's ACK. For a single dead letter, correct the underlying failure, confirm the same record twice and verify one downstream result. [Alert conversation and permissions](console.md#ai-告警助手)

## Capacity testing

See the [load testing guide (Chinese)](load-testing.md) for parameter ranges, metric definitions and the latest 10,000-device results.

Build a local image with `make image`, or set `APP_IMAGE` to one already built. Start small on a machine with spare CPU, memory and disk. Each invocation creates its own Compose network and databases, prints the measurements and removes the stack and volumes on exit.

```sh
scripts/test-capacity.sh
CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 scripts/test-capacity.sh \
  -devices=1000 -seconds=10 -telemetry=500 -commands=200 -api=50 -reconnect
```

The generator seeds identities for five tenants in PostgreSQL and authenticates a separate MQTT client for each device. Registration time is excluded. Use `-sweep` to verify a reading from every device at up to 100 messages/s. The optional reconnect phase disconnects the fleet and reconnects with at most 32 attempts in flight.

For simultaneous traffic, add `-mixed=1h` (10 seconds to 24 hours). Each mixed window runs for up to 30 seconds. Verification finishes before the next window starts by default. Add `-continuous` to schedule the next window while checking results from the previous one. Report both active and wall time.

```sh
CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 scripts/test-capacity.sh \
  -devices=10000 -mixed=1h -telemetry=100 -commands=20 -api=1 -reconnect
```

By default telemetry, commands and concurrent status reads run in separate steps. Their flags set maximum messages/s, commands/s and simultaneous readers. Zero disables a phase. Warmup samples are separate. The generator verifies telemetry IDs in both stores and matches command IDs to committed ACKs. Repeated command IDs fail the run even across window boundaries. Completion latency runs from the scheduled send to the PostgreSQL commit of the TDengine completion marker or successful command result. The test database enables `track_commit_timestamp` for this measurement.

A missed offered rate or completion P95 above 2 seconds stops that ramp. The status read cutoff is 1 second. These are test guardrails. Check the final verified counts, Kafka lag, oldest pending records and container statistics alongside latency. Compare Worker counts on identical hardware with a fixed partition count (one to twelve, at least one per Worker). Run [database benchmarks](../CONTRIBUTING.md#console-and-database-regression-tests) separately to avoid contention.

## Dead-letter replay

Check the exit code before interpreting counts. Kafka must return valid topic metadata and assign all partitions to this invocation. Run only one CLI per stage at a time. Each partition is scanned to its first observed high watermark, subject to the overall replay limit. A connection, group, fetch or commit error exits nonzero. `-idle-timeout` bounds Kafka response waits. A timeout does not prove the queue is empty.

Partition IDs and starting offsets determine the scan order. The CLI rotates after at most 16 records per partition. For `expired offsets [a,b)`, check backups for that partition. If you accept the loss, include `-resume-earliest` in both preview and execution to resume at b. This cannot restore deleted records.

The preview prints the exclusive end offset (`endExclusive`) for each partition. For every action it includes the source, partition, offset, SHA-256 and validated tenant, device and command or message ID. It omits the raw payload. The `confirm` token binds the digest to each partition’s end offset. New arrivals wait for the next batch. Changes to assignments, starting offsets, retention gaps, reviewed records or actions stop execution before writes and require a new preview.

`-limit` defaults to 100 actions. `-scan-limit` defaults to 10,000 inspected records, including malformed entries and other stages. Planning stops at the first limit. Confirming a skip-only batch (`planned=0`) advances past inspected records. Reduce the limits and preview again if you exceed the 64 MiB plan budget or the ten-minute invocation timeout.

The CLI commits each processed action and flushes the remaining skipped offsets together at the end. A transient failure stops execution before committing the failed record. Check `replayed` and `skipped` because `planned` includes ACK conflicts discovered during execution.

Specify exactly one known `-stage`. Each stage advances its own `iot-dlq-replay-<stage>` offsets. The CLI has no all-stage group or group override. Both `-limit` and `-idle-timeout` must be positive. Check topic, partition and offset first. Console replay has a separate ledger, so choose one recovery path per record. Check downstream results before retrying after an interrupted offset commit or Kafka offset expiry.

1. Identify the failing stage from the alert. Inspect records with `-dry-run`, which leaves the Kafka consumer offsets untouched.

   ```sh
   kubectl exec -n iot deploy/device-worker -- /usr/local/bin/dlq-replay \
     -brokers '<bootstrap>:9092' -stage '<stage>' -limit 20 -scan-limit 10000 -dry-run
   ```

2. Fix the underlying failure. Review pending commands before replay because a replay can trigger device action. An ACK-only replay applies the persisted result without sending the command again.
3. Review the plan and replace only `-dry-run` with `-confirm '<token>'` using the entire value after `confirm=`, including the colons and offsets. Preview each batch again and finish within the Kafka DLQ retention window.

## Run individual services from source

Start the same dependencies, then set connection URLs, credentials, and development settings using [`.env.example`](../.env.example). Run `make web-build` before starting the gateway if you need the console. Export the configured variables in each terminal and run one line per service. The HTTP listeners need distinct ports on a shared host.

```sh
go run ./cmd/iot-core
LISTEN_ADDR=127.0.0.1:8080 go run ./cmd/management-api
LISTEN_ADDR=127.0.0.1:8081 go run ./cmd/telemetry-ingestor
LISTEN_ADDR=127.0.0.1:8082 go run ./cmd/device-worker
```

Set `EMQX_CLIENT_ID_SUFFIX=local` as in the example environment. Core identifies each MQTT service by its complete client ID. Assign a distinct suffix to each replica of the same service.

When invoking Go tests directly, set `IOT_POSTGRES_TEST_DSN` to a dedicated PostgreSQL database to enable the integration tests. Test schemas are created and removed by the tests.
