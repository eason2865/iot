# ADR 0012: Measurement history for charts and CSV

## Decision

Keep the device chart and CSV export on the same PostgreSQL query. Both read the original numeric payload, group it into at most 240 buckets, and return the mean and the number of samples. A caller can select the device event clock or the platform receipt clock. The half-open interval includes the start and excludes the end, including when a request has finer precision than the stored timestamp.

The telemetry inbox deduplicates by tenant, device and message ID. Two distinct messages with the same device timestamp both count. The current TDengine projection stores a payload digest and length, so moving this read there would first require a numeric projection with equivalent replay, timestamp and clock semantics.

## Local sizing evidence

On an Apple M4 with local PostgreSQL 16, the benchmark seeded 50 devices reporting every minute for 30 days, giving 2,160,000 rows and 847 MiB including indexes. Each timed query aggregated 43,200 SOC samples for one device. With five sequential reads per clock, mean latency in milliseconds was:

| Clock | 3.20 | 3.21 |
| --- | ---: | ---: |
| Device event | 110 | 129 |
| Platform receipt | 124 | 115 |

These are local sequential averages. They do not measure concurrent ingest, production tail latency or retention costs. Revisit the storage decision when fleet size, sampling cadence, retention and a latency target are known. Compare the same curves and sample counts under concurrent writes before switching the read path.

To repeat against a disposable PostgreSQL database, set `IOT_POSTGRES_TEST_DSN` and run:

```sh
go test ./internal/platform -run '^$' -bench '^BenchmarkEnergyHistory30Days$' -benchtime=5x -v
```

The fixture uses an isolated schema, includes indexes in the size measurement and removes the schema on completion.
