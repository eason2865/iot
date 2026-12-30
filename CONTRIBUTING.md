# Contributing

Thanks for taking the time to improve IoT Platform.

## Development Setup

Use protoc 37.1 with the plugins installed by `make proto-tools` to regenerate Go bindings.

Run `pnpm run typecheck` in `web/` to check the build configuration and browser tests with TypeScript 7 and the application with `vue-tsc`. The private `tools/vue` workspace isolates the TypeScript 6 API required by Vue's checker. Install from the workspace root with `pnpm install --frozen-lockfile`. Keep pnpm's default release-age checks enabled when updating the lockfile.

Install the Go toolchain specified in `go.mod`. Use Node.js 26 and the pnpm version in [the frontend manifest](web/package.json) for console and binary builds.

Run `make test` for a fast local check and `make test-all` before release. See [test targets and prerequisites](docs/local-development.md#end-to-end-verification). Use `make test-report` to inspect the latest run of each target without starting services. Check the revision and rerun stale targets. Plain `go test ./...` can exit successfully when database and broker tests skip.

Put new tests requiring external services in `*_integration_test.go`. For a mixed file, list only the dependent test names in [selection.py](scripts/tests/selection.py). A test requiring a dedicated outage or listener must have a corresponding runnable stage and an explicit package and name check. Keep service tests in the ordinary integration run unless they require a separate environment. Any selected test or subtest that skips fails the stage.

## Initialization

Develop against a fresh installation. Edit the final definitions in [db/init.sql](db/init.sql) for all PostgreSQL objects and grants. Update callers, fixtures, deployment settings and docs together. Reuse each component’s initializer across environments and remove superseded setup paths. Verify against an empty database with `make test-e2e`.

## Console and database regression tests

PostgreSQL regressions use `IOT_POSTGRES_TEST_DSN` and create their own schemas. The Kafka integration tests use `IOT_KAFKA_TEST_BROKERS`. Run `make test-race` when changing concurrent code. TDengine regressions use `IOT_TDENGINE_TEST_DSN` on a disposable instance. Integration tests skip when their connection settings are absent. The Worker replacement test requires `IOT_ACK_TEST_BROKER` on an isolated EMQX broker with anonymous access. CI supplies all four services, runs the Go suite, race detector and vet, builds the console and binaries, runs the Chromium regressions, renders the Helm profiles, and checks generated protobuf files. [CI workflow](.github/workflows/ci.yml)

Run the browser checks against the production console build. They cover a tenant switch with a pending action preview, device alarm confirmation and notification retries, model catalog loading, vehicle and measurement workflows, and OTA model capabilities and rollout selection.

```bash
(cd web && pnpm install --frozen-lockfile && pnpm exec playwright install chromium)
make test-frontend
```

To measure mixed PostgreSQL load, set `IOT_POSTGRES_TEST_DSN` to a disposable PostgreSQL test database with permission to create schemas. Run from the repository root:

```bash
go test ./internal/console -run '^$' -bench '^BenchmarkFleetMixedLoad$' -benchtime=100x -count=1 -timeout=12m -v
```

By default the benchmark seeds 2.16 million samples across 50 devices for 30 days. Append `-args -fleet-devices=232` or `-args -fleet-devices=1158` to seed 10,022,400 or 50,025,600 samples at the same per-device cadence. For the larger runs increase `-timeout` to 90m and allow space for data, indexes, WAL and temporary files. Each round overlaps a 24-hour tenant overview, a 31-day device chart, a 31-day CSV export and a forecast history read over the same window, while a separate producer offers one new sample every 10 ms. It reports P95 for each read, PostgreSQL admission, and visibility from another connection, plus the actual write count and table/index growth in bytes. This benchmark exercises the PostgreSQL fallback for history without a TDengine reader. The forecast read measures the PostgreSQL series query. Other read timings include Core gRPC, with the console handler also formatting chart and CSV responses. Admission starts at the ingestor’s storage call. To include MQTT, Kafka and TDengine, run the deployment checks above.

With the same test DSN, run `go test ./internal/pipeline -run '^$' -bench '^BenchmarkDispatchClaim$' -benchtime=50x -count=1` to measure single-command claim latency. Each case seeds 50,000 pending commands and checks the selected command or the absence of eligible work. Compare all four cases, including queues where every device's first command is backing off.

## Testing operations diagnostics

Run `go test -race ./internal/opsagent` and `go test ./internal/httpkit -run TestCommandReadCredential` when changing a diagnostic tool or credential boundary. Exercise the opt-in deployment with `helm template iot charts/iot --set alertAssistant.enabled=true`. When a service boundary or message flow changes, update the affected diagrams in both languages under `docs/images/`. The standalone site bundles both languages of the architecture and command lifecycle diagrams in `docs/site/assets/`. Keep the Chinese (`.svg`) and English (`.en.svg`) copies and their image dimensions in sync.

## Commit Messages

Use `type: description` or `type(scope): description`. Choose `feat` for a new feature and `fix` for a bug fix. Other common types include `refactor`, `perf`, `docs`, `test`, `build`, `ci`, and `chore`. Use a short description that names the change.

For example, `refactor(worker): remove duplicate Kafka initialization` describes a cleanup, and `ci: authenticate protoc release lookup` describes a workflow change. Mark a breaking change with `!` before the colon or a `BREAKING CHANGE:` footer explaining the impact. [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/)

## Release versions

Tag each commit on `main` with the next numeric Git tag and push the commit and tag together. A documentation or test-only change gets a Git tag without republishing the application. For a new application release, align the image tag, Helm `appVersion`, regional image example and supported version in [SECURITY.md](SECURITY.md). Use the corresponding three-part chart version, for example `6.39.0` for application `6.39`. For a chart-only release increment the chart version independently and keep the deployed image version.

Record the application version actually tested in [load testing](docs/load-testing.md). Identify a separate harness revision when it changes the measurement. Keep the latest result per scenario and distinguish short runs from uninterrupted long runs.

## Pull Request Checklist

- Keep changes focused on one topic.
- Run `gofmt` on Go files.
- Run `make test` and the integration or browser checks relevant to the change.
- Update documentation when behavior, configuration, API contracts, or deployment steps change.
- Do not commit local secrets, `.env` files, generated binaries, or `ai_handover.md`.

## Reporting Issues

When filing an issue, include:

- What you expected to happen.
- What happened instead.
- How to reproduce it.
- Relevant logs, configuration, and component names.

For security-sensitive reports, follow [SECURITY.md](SECURITY.md) instead of opening a public issue.
