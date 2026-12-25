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
