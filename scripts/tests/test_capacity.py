import subprocess
import tempfile
import unittest
from pathlib import Path


class SamplingTest(unittest.TestCase):
    def test_emqx_auth_timeout_is_distinct_from_login_rejection(self):
        logs = (
            'msg: http_connector_do_request_failed, reason: timeout, connector: <<"authn:http:1">>\n'
            'msg: send_error, id: <<"authn:http:1">>, reason: {recoverable_error,timeout}\n'
            'msg: authentication_failure, reason: not_authorized\n'
            'msg: http_connector_do_request_failed, reason: timeout, connector: <<"authz:http:1">>\n'
            'msg: authentication_failure, reason: not_authorized\n'
        )
        for extra in ("", "check_oom_shutdown mailbox_overflow", "dropped_msg_due_to_mqueue_is_full"):
            with self.subTest(extra=extra):
                result = subprocess.run(["bash", "-c", "source scripts/loadtest/sampling.sh; summarize_emqx"],
                                        input=logs + extra, capture_output=True, text=True)
                self.assertEqual(result.returncode, int(bool(extra)), result.stderr)
                self.assertIn("auth_http_timeout_logs=1 authentication_failure_logs=2", result.stdout)

    def test_invalid_group_commit_delay_stops_before_docker(self):
        for delay in ("-1", "100001", "3ms"):
            with self.subTest(delay=delay):
                result = subprocess.run(["bash", "-c", 'CAPACITY_COMMIT_DELAY_US=$1 bash scripts/test-capacity.sh',
                                         "bash", delay], capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Expected CAPACITY_COMMIT_DELAY_US", result.stderr)

    def test_memory_pressure_does_not_change_safety_budget(self):
        script = """
            source scripts/loadtest/guard.sh
            project=test
            bounded() { cat; }
            storage_memory postgres
        """
        counters = ("950\n1000\nactive_file 50\ninactive_file 30\nfile_dirty 10\n"
                    "file_writeback 10\nanon 700\nshmem 120\n")
        extra = ("memory_some_us 190\npgmajfault 31\nswap_bytes 0\n"
                 "guest_available_kib 512\npswpin 12\npswpout 14\n")
        for sample in (counters, counters + extra):
            with self.subTest(sample=sample):
                output = subprocess.run(["bash", "-c", script], input=sample, check=True,
                                        capture_output=True, text=True).stdout
                self.assertTrue(output.startswith("89.00 anon=700 shmem=120 clean_file=60"))
                if sample == counters:
                    self.assertNotIn("swap", output)
                else:
                    self.assertIn("memory_some_us=190 pgmajfault=31 swap_bytes=0", output)
                    self.assertIn("guest_swap_in_pages=12 guest_swap_out_pages=14", output)

    def test_host_swap_uses_system_page_size(self):
        for counters, page_size, expected in (
            ("Swapins:  12000000.\nSwapouts:  3.\n", 16384, "196608000000 out_bytes=49152"),
            ("pswpin 0\npswpout 10\n", 4096, "0 out_bytes=40960"),
            ("pswpin 0\n", 4096, None),
        ):
            with self.subTest(page_size=page_size, counters=counters), tempfile.TemporaryDirectory() as folder:
                script = 'source scripts/loadtest/sampling.sh; dir=$1; parse_swap "$2" 1798681611.623581000'
                result = subprocess.run(["bash", "-c", script, "test", folder, str(page_size)],
                                        input=counters, capture_output=True, text=True)
                if expected is None:
                    self.assertNotEqual(result.returncode, 0)
                else:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.strip(), "host_swap in_bytes=" + expected + " epoch_ms=1798681611623")

    def test_host_swap_intervals_span_valid_samples_only(self):
        with tempfile.TemporaryDirectory() as folder:
            result = subprocess.run(["bash", "-euc", """
                source scripts/loadtest/sampling.sh
                dir=$1
                sample() {
                    printf 'pswpin %s\\npswpout %s\\n' "$2" "$3" | parse_swap 4096 "$1"
                }
                (sample 100.250 10 20)
                if sample 102.500 11 invalid; then exit 1; fi
                sample 106.125 12 23
                sample 110.125 1 24
                sample 109.125 2 25
                sample 114.125 2 25
            """, "test", folder], check=True, capture_output=True, text=True)
        lines = result.stdout.splitlines()
        self.assertEqual(len(lines), 5)
        for i in (0, 2, 3):
            self.assertNotIn("interval_ms", lines[i])
        self.assertIn("interval_ms=5875 delta_in_bytes=8192 delta_out_bytes=12288", lines[1])
        self.assertIn("interval_ms=5000 delta_in_bytes=0 delta_out_bytes=0", lines[4])

    def test_resource_guard_retry_and_stop(self):
        script = """
            set -o pipefail
            source scripts/loadtest/sampling.sh
            source scripts/loadtest/guard.sh
            dir=$1 mode=$2 project=test runner=generator
            targets=(worker:8080)
            sleep() { [[ ! -f "$dir/calls" ]]; }
            storage_memory() { echo 30; }
            bounded() {
                case "$2 $3" in
                    'docker ps')
                        if [[ $mode == ps_timeout || $mode == ps_retry && ! -e "$dir/ps" ]]; then
                            touch "$dir/ps"; echo 'partial'; return 124
                        fi
                        printf 'abc\\ndef\\n' ;;
                    'docker stats')
                        echo "$1 ${@:7}" >> "$dir/calls"
                        case "$mode:$1" in
                            recover:10|timeout:*|retry_hot:10)
                                echo 'test-worker-1 99% partial'
                                return 124 ;;
                            error:*) return 1 ;;
                        esac
                        for name in postgres kafka tdengine emqx; do
                            echo "test-$name-1 20% ok"
                        done
                        case "$mode" in
                            missing) return 0 ;;
                            hot|retry_hot) echo 'test-worker-1 90% hot' ;;
                            *) echo 'test-worker-1 25% ok' ;;
                        esac ;;
                    'df -Pk') echo 'host 0 0 20000000' ;;
                    'docker exec')
                        if [[ $mode == df_timeout || $mode == df_retry && ! -e "$dir/df" ]]; then
                            touch "$dir/df"; printf 'filesystem size used free\\ndata 0 0 1\\n'; return 124
                        fi
                        echo 'filesystem size used free'
                        if [[ $mode == disk ]]; then echo 'data 0 0 15728639'
                        else echo 'data 0 0 20000000'; fi ;;
                    'docker stop') touch "$dir/stopped" ;;
                    *) return 2 ;;
                esac
            }
            init_sampling
            guard_capacity
        """
        for mode in ('recover', 'timeout', 'error', 'missing', 'hot', 'retry_hot', 'disk',
                     'ps_retry', 'ps_timeout', 'df_retry', 'df_timeout'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as folder:
                result = subprocess.run(["bash", "-euc", script, "test", folder, mode],
                                        capture_output=True, text=True, timeout=5)
                directory = Path(folder)
                failed = mode not in ('recover', 'ps_retry', 'df_retry')
                self.assertEqual(result.returncode, int(failed), result.stderr)
                self.assertEqual((directory / 'monitor_failed').exists(), failed)
                self.assertEqual((directory / 'stopped').exists(), failed)
                self.assertEqual((directory / 'sample.stats').read_text().split()[1:],
                                 ['0', '1', '1', '1'] if failed else ['1', '1', '0', '0'])
                calls = [] if mode == 'ps_timeout' else ['10 abc def']
                if mode in ('recover', 'timeout', 'retry_hot'):
                    calls.append('5 abc def')
                if calls:
                    self.assertEqual((directory / 'calls').read_text().splitlines(), calls)
                else:
                    self.assertFalse((directory / 'calls').exists())
                retries = int(mode.startswith(('ps_', 'df_')) or len(calls) > 1)
                self.assertEqual(result.stderr.count('resource_probe_retry'), retries)
                self.assertNotIn('partial', result.stdout)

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
                project=test
                docker() {
                    [[ $1 == exec && $2 == test-postgres-1 ]] || return 1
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

    def test_mixed_sampling_tracks_actual_start(self):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(["bash", "-euc", """
                set -o pipefail
                source scripts/loadtest/sampling.sh
                dir=$1
                targets=(management-api:9100)
                mixed_traffic=1
                now=100
                date() { echo "$now"; }
                scrape_metrics() {
                    echo "$1" >>"$dir/flags"
                    : >"$dir/metrics"
                    echo "management-api:9100 1 $((1-$1+ready)) ok - -" >"$dir/checks"
                }
                sample() {
                    record_sample stats 1
                    collect_postgres
                    collect_metrics
                }
                project=test
                collect_host_swap() { :; }
                bounded() { echo 'postgres_io {}'; }
                ready=0
                init_sampling
                echo "connections target=10000" | track_load_phase
                for now in 140 180 220; do sample; done
                if finish_sampling; then exit 1; fi
                echo mixed_start | track_load_phase
                now=225; sample
                if finish_sampling; then exit 1; fi
                ready=1; now=230; sample
                finish_sampling
                ready=0; now=275; sample
                now=295; sample
                if finish_sampling; then exit 1; fi
                if (exit 2) | track_load_phase; then exit 1; fi
            """, "test", directory], check=True, capture_output=True, text=True)
            self.assertEqual((Path(directory) / "flags").read_text().split(),
                             ["0", "0", "0", "1", "1", "1", "1"])
            self.assertIn("sample_gap_seconds=65", result.stderr)
            self.assertIn("no_complete_mixed_sample", result.stderr)

    def test_reconnect_cannot_cover_missing_mixed_postgres_sample(self):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(["bash", "-euc", """
                source scripts/loadtest/sampling.sh
                dir=$1 project=test mixed_traffic=1
                targets=(management-api:9100)
                collect_host_swap() { :; }
                bounded() { echo 'postgres_io {}'; }
                init_sampling
                record_sample stats 1
                collect_postgres
                echo mixed_start | track_load_phase
                record_sample management-api:9100 1
                record_mixed_sample management-api:9100 1
                bounded() { echo mixed_end | track_load_phase >&2; echo 'postgres_io {}'; }
                collect_postgres
                bounded() { echo 'postgres_io {}'; }
                collect_postgres
                finish_sampling
            """, "test", directory], capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            self.assertIn("no_complete_mixed_sample source=postgres", result.stderr)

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
