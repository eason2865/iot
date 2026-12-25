"""Exercise the installed Node reporter with real suite and test events."""
import os
from pathlib import Path
import tempfile
import unittest

import frontend


class NodeContractTest(unittest.TestCase):
    def test_skips_are_not_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            tests = Path(directory)
            fixture = tests / "example.test.mjs"
            for body in (
                'describe.skip("group", () => it("child", () => {}));',
                'suite.skip("group", () => it("child", () => {}));',
                'test("case", t => t.skip(""));',
                'test("case", t => t.todo(""));',
            ):
                with self.subTest(body=body):
                    fixture.write_text('import test, {describe, suite, it} from "node:test";\n'
                                       'describe("regular", () => it("works", () => {}));\n' + body)
                    stage = {}
                    with self.assertRaisesRegex(RuntimeError, "incomplete frontend"):
                        frontend.unit(stage, os.environ, tests)
                    self.assertEqual(stage["top"], {"pass": 1, "fail": 0, "skip": 1})


if __name__ == "__main__":
    unittest.main()
