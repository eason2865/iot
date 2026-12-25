import os
import subprocess
from pathlib import Path
import unittest
from unittest.mock import patch

import frontend
import run


class FrontendCoverageTest(unittest.TestCase):
    def test_runtime_preserves_browser_and_proxy_but_removes_selection(self):
        with patch.dict(os.environ, NODE_OPTIONS="--test-name-pattern=^NoMatchingTestAnywhere$",
                        NODE_TEST_CONTEXT="child-v8", PW_TEST_REUSE_CONTEXT="1",
                        PLAYWRIGHT_JSON_OUTPUT_NAME="other", PLAYWRIGHT_CHANNEL="chrome",
                        HTTPS_PROXY="test-proxy", IOT_POSTGRES_TEST_DSN="existing",
                        COMPOSE_FILE="external", IOT_TEST_LOCAL_S3="1", IOT_TEST_WEB_BUILT="1", PWTEST_WATCH="1"):
            env = run.managed_env()
            for name in ("NODE_OPTIONS", "NODE_TEST_CONTEXT", "PW_TEST_REUSE_CONTEXT",
                         "PLAYWRIGHT_JSON_OUTPUT_NAME", "IOT_POSTGRES_TEST_DSN", "PWTEST_WATCH",
                         "COMPOSE_FILE", "IOT_TEST_LOCAL_S3", "IOT_TEST_WEB_BUILT"):
                self.assertNotIn(name, env)
            self.assertEqual(env["PLAYWRIGHT_CHANNEL"], "chrome")
            self.assertEqual(env["HTTPS_PROXY"], "test-proxy")
            ci = run.managed_env("ci")
            self.assertEqual(ci["IOT_POSTGRES_TEST_DSN"], "existing")
            self.assertNotIn("IOT_TEST_LOCAL_S3", ci)

    def test_standalone_frontend_stops_before_tests_on_build_failure(self):
        summary = {"stages": []}
        env = run.managed_env("frontend")
        failure = subprocess.CalledProcessError(2, "make")
        with patch("subprocess.run", side_effect=failure) as build, \
                patch.object(frontend, "unit") as unit, patch.object(frontend, "browser") as browser, \
                self.assertRaises(subprocess.CalledProcessError):
            run.run("frontend", summary, Path("."), env)
        build.assert_called_once_with(("make", "web-build"), check=True, env=env)
        self.assertEqual(summary["stages"], [{"name": "frontend build", "status": "FAIL"}])
        unit.assert_not_called()
        browser.assert_not_called()

    def test_file_pass_cannot_replace_a_case(self):
        files = [Path("a.test.mjs"), Path("b.test.mjs")]
        events = [["enqueue", str(files[0].resolve()), "one"], ["pass", str(files[0].resolve()), "one"]]
        for selected in ([], events, events + [["enqueue", str(files[1].resolve()), "two"]]):
            with self.assertRaises(RuntimeError):
                frontend.verify_node({}, files, selected)

    def test_browser_requires_matching_ids_and_results(self):
        def report(test_id, results):
            case = dict(projectName="chrome", results=results, status="expected")
            return dict(suites=[dict(specs=[dict(id=test_id, tests=[case])])], errors=[])
        inventory = report("original", [])
        passed = [dict(status="passed")]
        frontend.verify_browser({}, inventory, report("original", passed))
        for actual in (report("other", passed), report("original", []),
                       report("original", [dict(status="skipped")]),
                       report("original", [dict(status="failed"), *passed])):
            with self.assertRaises(RuntimeError):
                frontend.verify_browser({}, inventory, actual)
