import json
import unittest

from results import verify


class CoverageTest(unittest.TestCase):
    def setUp(self):
        self.stage = {}
        self.events = []
        self.required = {("iot/example", "TestParent")}

    def emit(self, action, name="", output=""):
        self.events.append(json.dumps(dict(Action=action, Package="iot/example", Test=name, Output=output)))

    def verify(self):
        verify(self.stage, [self.events], self.required)

    def test_child_skip_fails_even_when_parent_passes(self):
        self.emit("output", "TestParent/db", "test.go:12: missing PostgreSQL")
        self.emit("output", "TestParent/db", "    --- SKIP: TestParent/db (0.00s)")
        self.emit("skip", "TestParent/db")
        self.emit("pass", "TestParent")
        with self.assertRaises(RuntimeError):
            self.verify()
        self.assertIn("missing PostgreSQL", self.stage["issues"][0])
        self.assertEqual(self.stage["sub"]["skip"], 1)

    def test_missing_and_wrong_package(self):
        self.emit("pass", "TestParent")
        self.required = {("iot/other", "TestParent")}
        with self.assertRaises(RuntimeError):
            self.verify()

    def test_empty_runs_fail(self):
        self.required.clear()
        self.emit("skip")
        with self.assertRaises(RuntimeError):
            self.verify()

    def test_package_without_tests_not_counted_as_test(self):
        self.emit("skip")
        self.emit("pass", "TestParent")
        self.emit("pass", "TestParent/sub")
        self.verify()
        self.assertEqual(self.stage["top"], {"pass": 1})
        self.assertEqual(self.stage["sub"], {"pass": 1})

    def test_failure_cannot_be_erased_by_pass(self):
        self.emit("fail", "TestParent")
        self.emit("pass", "TestParent")
        with self.assertRaises(RuntimeError):
            self.verify()


class SelectionTest(unittest.TestCase):
    def test_external_flags_cannot_select_a_single_test(self):
        import run
        from unittest.mock import patch
        with patch.dict("os.environ", GOFLAGS="-run=^TestOnly$ -skip=TestOther"):
            self.assertEqual(run.managed_env()["GOFLAGS"], "-mod=readonly")

    def test_same_name_in_two_packages(self):
        from selection import batches
        found = {("iot/a", "TestSame"), ("iot/b", "TestSame"), ("iot/a", "TestOther")}
        excluded = {("iot/a", "TestSame")}
        selected = {(pkg, name) for packages, skipped in batches(found, excluded)
                    for pkg, name in found if pkg in packages and name not in skipped}
        self.assertEqual(selected, found - excluded)

    def test_partial_green_run_is_a_failure(self):
        expected = {("iot/a", "TestOne"), ("iot/a", "TestTwo")}
        stream = [json.dumps(dict(Action="pass", Package="iot/a", Test="TestOne"))]
        stage = {}
        with self.assertRaises(RuntimeError):
            verify(stage, [stream], expected, exact=True)
        self.assertIn("missing PASS: iot/a.TestTwo", stage["issues"])

    def test_full_summary_survives_unit_and_head_change(self):
        import results
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from unittest.mock import patch
        with TemporaryDirectory() as tmp, patch.object(results, "_checkout", Path(tmp)), \
                patch.object(results, "revision") as rev:
            rev.return_value = dict(head="first", dirty=False, tag="1")
            results.save(dict(results.start("all"), status="PASS"))
            rev.return_value = dict(head="second", dirty=True, tag="2", changes="a")
            results.save(dict(results.start("unit"), status="PASS"))
            summary = results.latest()
            self.assertIn("Current HEAD: second\n", summary)
            self.assertIn("all: STALE", summary)
            self.assertIn("unit: PASS", summary)
            rev.return_value = dict(rev.return_value, changes="b")
            self.assertIn("unit: STALE", results.latest())


class RunStatusTest(unittest.TestCase):
    def test_changes_and_interruptions_do_not_pass(self):
        import run
        import results
        from contextlib import redirect_stdout
        from io import StringIO
        from unittest.mock import patch
        for outcome, status in [(None, "STALE"), (KeyboardInterrupt(), "INTERRUPTED"),
                                (RuntimeError("failed"), "FAIL")]:
            with self.subTest(status=status), patch("sys.argv", ["run.py", "unit"]), \
                    patch.object(run, "run", side_effect=outcome), patch.object(results, "save"), \
                    patch.object(run.signal, "signal"), patch.dict("os.environ", GITHUB_STEP_SUMMARY=""), \
                    patch.object(results, "revision", side_effect=[
                        dict(head=head, tag="", dirty=False) for head in ("before", "after")
                    ]), redirect_stdout(StringIO()) as output:
                self.assertNotEqual(run.main(), 0)
                self.assertIn("unit: " + status, output.getvalue())
