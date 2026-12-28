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
                targets=(worker:8080 worker-2:8080)
                now=100
                date() { echo "$now"; }
                compose=(stub)
                stub() {
                    case "$*" in
                        *psql*) [[ $now != 110 ]] && echo "postgres_io {}" ;;
                        *) echo "worker:8080 go_gc_duration_seconds_count 1"
                           if ((now >= 130)); then echo "worker-2:8080 go_gc_duration_seconds_count 2"; fi ;;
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
            self.assertIn("source=worker-2:8080 last_success=130 coverage=1/3 "
                          "consecutive_failures=0 max_consecutive_failures=2", result.stdout)
            self.assertIn("source=postgres last_success=130 coverage=2/3", result.stdout)
            gaps = (Path(directory) / "sample_gaps").read_text().splitlines()
            self.assertEqual(len(gaps), 2)
            self.assertTrue(all("source=worker" in line for line in gaps))
