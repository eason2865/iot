import subprocess
import tempfile
import unittest
from pathlib import Path


class SamplingTest(unittest.TestCase):
    def test_gaps_and_clock_reversal(self):
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run(["bash", "-euc", """
                source scripts/loadtest/sampling.sh
                dir=$1
                check_sample_gap 100 160
                check_sample_gap 160 221
                check_sample_gap 221 220
                check_sample_gap 220 230
            """, "test", directory], check=True)
            gaps = (Path(directory) / "sample_gaps").read_text().splitlines()
            self.assertEqual([line.split()[0] for line in gaps],
                             ["sample_gap_seconds=61", "sample_gap_seconds=-1"])

    def test_source_failure_recovery_and_tail(self):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(["bash", "-euc", """
                source scripts/loadtest/sampling.sh
                dir=$1
                targets=(management-api:9100 management-api:9101)
                bounded() { shift; "$@"; }
                good() {
                    echo "$1 scrape_ok"
                    echo "$1 go_gc_duration_seconds_count 1"
                    echo "$1 iot_http_requests_total 1"
                }
                now=100
                date() { echo "$now"; }
                compose=(stub)
                stub() {
                    case "$*" in
                        *psql*) [[ $now != 110 ]] && echo "postgres_io {}" ;;
                        *) good management-api:9100
                           if ((now >= 130)); then good management-api:9101; fi ;;
                    esac
                }
                init_sampling
                for now in 110 120 130; do
                    record_sample stats 1
                    collect_postgres
                    collect_metrics
                    if ((now == 120)) && finish_sampling; then exit 1; fi
                done
                finish_sampling
                now=190
                record_sample stats 1
                collect_postgres
                if finish_sampling 191; then exit 1; fi
            """, "test", directory], check=True, capture_output=True, text=True)
            self.assertIn("source=management-api:9101 last_success=130 coverage=1/3 "
                          "consecutive_failures=0 max_consecutive_failures=2", result.stdout)
            self.assertIn("source=postgres last_success=130 coverage=2/3", result.stdout)
            gaps = (Path(directory) / "sample_gaps").read_text().splitlines()
            self.assertEqual(len(gaps), 2)
            self.assertTrue(all("source=management-api" in line for line in gaps))

    def test_wait_for_all_worker_probes(self):
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run(["bash", "-euc", """
                source scripts/loadtest/sampling.sh
                dir=$1
                sleep() { :; }
                n=0
                scrape_metrics() {
                    n=$((n+1))
                    {
                        echo "device-worker:8080 1 1 ok - -"
                        case $n in
                            1) echo "worker-2:8080 1 0 unknown lag -" ;;
                            2) echo "worker-2:8080 1 1 degraded - mqtt" ;;
                            3) echo "worker-2:8080 1 1 ok - -" ;;
                            *) exit 1 ;;
                        esac
                    } > "$dir/checks"
                }
                wait_worker_metrics
                [[ $n == 3 ]]
            """, "test", directory], check=True, timeout=4)

    def test_probe_deadline(self):
        result = subprocess.run(["python3", "scripts/loadtest/bounded.py", "0.1",
                                 "sleep", "30"], timeout=3, capture_output=True)
        self.assertEqual(result.returncode, 124)

    def test_critical_metrics_and_health_are_distinct(self):
        from scripts.loadtest.metrics import inspect, SQL, LATENCY, KAFKA
        runtime = ["go_gc_duration_seconds_count 1"]
        for name in ["worker-2", "ingestor-3", "iot-core", "management-api"]:
            self.assertTrue(inspect(name + ":8080", runtime, True)[0])
        samples = runtime + [f"{name} 1" for name in SQL | LATENCY]
        for kind in ("telemetry", "command"):
            samples.extend(f'{name}{{kind="{kind}"}} 1' for name in KAFKA)
        for part in ("kafka_telemetry", "kafka_command", "tdengine_schema", "mqtt"):
            samples.append(f'iot_worker_component_up{{component="{part}"}} {int(part != "mqtt")}')
        missing, down = inspect("device-worker:8080", samples, True)
        self.assertFalse(missing)
        self.assertEqual(down, {"iot_worker_component_up/mqtt"})
        samples.remove('iot_kafka_consumer_lag{kind="telemetry"} 1')
        self.assertEqual(inspect("worker-2:8080", samples, True)[0],
                         {"iot_kafka_consumer_lag/telemetry"})
