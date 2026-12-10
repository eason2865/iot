# Contributing

Thanks for taking the time to improve IoT Platform.

## Development Setup

Install the Go toolchain specified in `go.mod`. Use Node.js 24 and the pnpm version in [the frontend manifest](web/package.json) for console and binary builds. To run the Go tests:

```bash
go test ./...
```

You can also use the Makefile:

```bash
make fmt-check
make test
make build
```

The [Release E2E workflow](.github/workflows/release-e2e.yml) builds the tagged image and runs all four deployment tests on a fresh Compose network. To reproduce it locally, run `make image` followed by `scripts/test-release-e2e.sh`. The script removes its containers and volumes on exit.

To run the same tests against an existing four-service test deployment, configure the endpoints. Set
`IOT_E2E_API_URL` (default `http://127.0.0.1:8080`) and `MANAGEMENT_API_TOKEN`
for its management gateway, and point `EMQX_URL`, `KAFKA_BROKERS`, `POSTGRES_DSN`,
and `TDENGINE_DSN` at the same test stack. Use `IOT_E2E=1` for the single-device
flow and recovery tests, or `IOT_E2E_LOAD=1` for five tenants and fifty devices. [Run all four checks](docs/local-development.md#end-to-end-verification)

Local validation artifacts belong in `outputs/`. Its nested Go module keeps
archived runners out of the project's package scan. To rebuild a standalone
runner with the project dependencies, run `go build -o /tmp/runner ./outputs/<case>/main.go` from the repository root.

## Console and database regression tests

PostgreSQL regressions use `IOT_POSTGRES_TEST_DSN` and create their own schemas. The Kafka integration tests use `IOT_KAFKA_TEST_BROKERS`. Run `go test -race ./internal/...` locally when changing concurrent code. TDengine regressions use `IOT_TDENGINE_TEST_DSN` on a disposable instance. Integration tests skip when their connection settings are absent. CI supplies all three services, runs the Go suite, race detector and vet, builds the console and binaries, runs the Chromium regressions, renders the Helm profiles, and checks generated protobuf files. [CI workflow](.github/workflows/ci.yml)

Run the browser checks against the production console build. They cover a tenant switch with a pending action preview, device alarm confirmation and notification retries, model catalog loading, vehicle and measurement workflows, and OTA model capabilities and rollout selection.

```bash
cd web
pnpm install --frozen-lockfile
pnpm run build
pnpm exec playwright install chromium
pnpm run test:browser
```

To measure mixed PostgreSQL load, set `IOT_POSTGRES_TEST_DSN` to a disposable PostgreSQL test database with permission to create schemas. Run from the repository root:

```bash
go test ./internal/console -run '^$' -bench '^BenchmarkFleetMixedLoad$' -benchtime=100x -count=1 -timeout=12m -v
```

The benchmark seeds 2.16 million samples across 50 devices for 30 days. Each round overlaps a 24-hour tenant overview, a 24-hour device chart and a 30-day CSV export, while a separate producer offers one new sample every 10 ms. It reports P95 for each read, PostgreSQL admission, and visibility from another connection, plus the actual write count and table/index growth in bytes. Read timings include Core gRPC, with the console handler also formatting chart and CSV responses. Admission starts at the ingestor’s storage call. To include MQTT, Kafka and TDengine, run the deployment checks above.

## Testing operations diagnostics

Run `go test -race ./internal/opsagent` and `go test ./internal/platform -run TestCommandReadCredential` when changing a diagnostic tool or credential boundary. Exercise the opt-in deployment with `helm template iot charts/iot --set alertAssistant.enabled=true`. Update both language editions of the architecture and command lifecycle diagrams when a flow changes.

## Commit Messages

Use `type: description` or `type(scope): description`. Choose `feat` for a new feature and `fix` for a bug fix. Other common types include `refactor`, `perf`, `docs`, `test`, `build`, `ci`, and `chore`. Use a short description that names the change.

For example, `refactor(worker): remove duplicate Kafka initialization` describes a cleanup, and `ci: authenticate protoc release lookup` describes a workflow change. Mark a breaking change with `!` before the colon or a `BREAKING CHANGE:` footer explaining the impact. [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/)

## Pull Request Checklist

- Keep changes focused on one topic.
- Run `gofmt` on Go files.
- Run `go test ./...`.
- Update documentation when behavior, configuration, API contracts, or deployment steps change.
- Do not commit local secrets, `.env` files, generated binaries, or `ai_handover.md`.

## Reporting Issues

When filing an issue, include:

- What you expected to happen.
- What happened instead.
- How to reproduce it.
- Relevant logs, configuration, and component names.

For security-sensitive reports, follow [SECURITY.md](SECURITY.md) instead of opening a public issue.
