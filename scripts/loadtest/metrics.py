"""Check the metrics emitted by each role in the capacity stack."""
import math
import re
import sys

SQL = {"go_sql_in_use_connections", "go_sql_max_open_connections",
       "go_sql_wait_count_total", "go_sql_wait_duration_seconds_total"}
LATENCY = {"iot_pipeline_duration_seconds_count", "iot_pipeline_duration_seconds_sum"}
KAFKA = {"iot_kafka_consumer_lag", "iot_kafka_lag_sample_up", "iot_kafka_broker_reachable"}
UP = {"iot_backlog_sample_up", "iot_kafka_lag_sample_up", "iot_kafka_broker_reachable",
      "iot_worker_component_up"}


def inspect(target, samples, mixed):
    required = {"go_gc_duration_seconds_count"}
    if target.startswith("management-api:"):
        required.add("iot_http_requests_total")
    else:
        required.update(SQL)
        if target.startswith("iot-core:"):
            required.add("iot_backlog_sample_up")
        elif target.startswith(("device-worker:", "worker-")):
            required.update(f"{key}/{kind}" for key in KAFKA for kind in ("command", "telemetry"))
            required.update(f"iot_worker_component_up/{name}" for name in
                            ("mqtt", "kafka_telemetry", "kafka_command", "tdengine_schema"))
    # Histograms are absent until a role actually receives work.
    if mixed and not target.startswith("iot-core:"):
        required.update(LATENCY)
    unhealthy = set()
    for line in samples:
        match = re.fullmatch(r'(\w+)(\{.*\})?\s+([^\s]+)', line)
        if not match:
            continue
        name, labels, raw = match.groups()
        try:
            value = float(raw)
        except ValueError:
            continue
        if not math.isfinite(value):
            continue
        label = re.search(r'(?:[{,])(?:kind|component)="([^"]+)"', labels or "")
        key = name + "/" + label[1] if label and (name in KAFKA or name in UP) else name
        required.discard(key)
        if name in UP and value != 1:
            unhealthy.add(key)
    return required, unhealthy


def main(path, mixed, *targets):
    samples = {}
    with open(path) as stream:
        for line in stream:
            target, _, sample = line.strip().partition(" ")
            if sample == "scrape_ok":
                samples[target] = []
            elif target in samples:
                samples[target].append(sample)
    for target in targets:
        missing, unhealthy = inspect(target, samples.get(target, []), mixed == "1")
        health = "degraded" if unhealthy else "unknown" if missing else "ok"
        print(target, int(target in samples), int(not missing), health,
              ",".join(sorted(missing)) or "-", ",".join(sorted(unhealthy)) or "-")


if __name__ == "__main__":
    main(*sys.argv[1:])
