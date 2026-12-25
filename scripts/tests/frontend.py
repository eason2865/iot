"""Match registered Node cases and discovered Playwright tests to their results."""
from collections import Counter
import json
from pathlib import Path
import subprocess


def check(stage, expected, passed, failed, skipped):
    stage["expected"] = sum(expected.values())
    stage["matched"] = sum((expected & passed).values())
    stage["top"] = {"pass": sum(passed.values()), "fail": failed, "skip": skipped}
    issues = stage.setdefault("issues", [])
    issues.extend(f"missing PASS: {key}" for key in expected - passed)
    issues.extend(f"unexpected PASS: {key}" for key in passed - expected)
    if not expected or failed or skipped or issues:
        raise RuntimeError("incomplete frontend test run")


def verify_node(stage, files, events):
    expected, passed = Counter(), Counter()
    failed = skipped = 0
    for action, file, name in events:
        key = (Path(file).resolve(), name)
        if action == "enqueue":
            expected[key] += 1
        elif action == "pass":
            passed[key] += 1
        else:
            stage.setdefault("issues", []).append(f"{action}: {file} {name}")
            skipped += action == "skip"
            failed += action != "skip"
    missing = {p.resolve() for p in files} - {file for file, _ in expected}
    for file in sorted(missing):
        stage.setdefault("issues", []).append(f"no registered tests: {file}")
    check(stage, expected, passed, failed, skipped)


def unit(stage, env, directory=Path("web/test")):
    tests = sorted(directory.glob("*.test.mjs"))
    if not tests:
        raise RuntimeError("no frontend unit tests")
    reporter = Path(__file__).with_name("node-events.mjs").resolve()
    proc = subprocess.run(["node", "--test", f"--test-reporter={reporter}", *tests],
                          env=env, text=True, stdout=subprocess.PIPE)
    verify_node(stage, tests, map(json.loads, proc.stdout.splitlines()))
    proc.check_returncode()


def browser_cases(suite):
    for spec in suite.get("specs", []):
        for test in spec["tests"]:
            yield (spec["id"], test["projectName"]), test
    for child in suite.get("suites", []):
        yield from browser_cases(child)


def verify_browser(stage, inventory, actual):
    expected = Counter(key for key, _ in browser_cases(inventory))
    passed = Counter()
    failed = skipped = 0
    for result in (inventory, actual):
        for error in result.get("errors", []):
            stage.setdefault("issues", []).append(error.get("message", "Playwright error"))
    for key, test in browser_cases(actual):
        attempts = [r["status"] for r in test["results"]]
        if test["status"] == "expected" and attempts == ["passed"]:
            passed[key] += 1
        elif "skipped" in attempts or test["status"] == "skipped":
            skipped += 1
        else:
            failed += 1
    check(stage, expected, passed, failed, skipped)


def browser(stage, tmp, env):
    runner = ["pnpm", "exec", "playwright"]
    if not env.get("PLAYWRIGHT_CHANNEL"):
        subprocess.run([*runner, "install", "chromium"], cwd="web", check=True, env=env)

    def collect(name, *options):
        path = tmp / (name + ".json")
        proc = subprocess.run([*runner, "test", "--forbid-only", *options,
                               "--output", str(tmp / "playwright")], cwd="web",
                              env=dict(env, IOT_TEST_WEB_BUILT="1", PLAYWRIGHT_JSON_OUTPUT_FILE=str(path)))
        if not path.exists():
            raise RuntimeError(f"missing Playwright {name}")
        return proc, json.loads(path.read_text())

    listing, inventory = collect("inventory", "--list", "--reporter=json")
    if listing.returncode or inventory.get("errors"):
        stage["issues"] = [e.get("message", "Playwright error") for e in inventory.get("errors", [])]
        raise RuntimeError("Playwright discovery failed")
    proc, actual = collect("browser", "--workers=3", "--reporter=list,json")
    verify_browser(stage, inventory, actual)
    proc.check_returncode()
