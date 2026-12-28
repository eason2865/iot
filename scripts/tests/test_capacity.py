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
