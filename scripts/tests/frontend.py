"""Read structured Playwright results and Node's TAP totals even after a failing command."""
import json
from pathlib import Path
import os
import re
import subprocess


def check(stage, passed, failed, skipped):
    stage["top"] = {"pass": passed, "fail": failed, "skip": skipped}
    if not passed or failed or skipped:
        raise RuntimeError("incomplete frontend test run")


def unit(stage):
    tests = sorted(str(p) for p in Path("web/test").glob("*.test.mjs"))
    if not tests:
        raise RuntimeError("no frontend unit tests")
    proc = subprocess.run(["node", "--test", "--test-reporter=tap", *tests], text=True, stdout=subprocess.PIPE)
    totals = dict(re.findall(r"^# (pass|fail|skipped|todo) (\d+)$", proc.stdout, re.M))
    for line in proc.stdout.splitlines():
        if " # SKIP" in line or " # TODO" in line or line.startswith("not ok"):
            stage.setdefault("issues", []).append(line)
    if proc.returncode or not totals:
        print(proc.stdout)
        proc.check_returncode()
    check(stage, int(totals["pass"]), int(totals["fail"]), int(totals["skipped"]) + int(totals["todo"]))


def browser(stage, tmp):
    if not os.environ.get("PLAYWRIGHT_CHANNEL"):
        subprocess.run(["pnpm", "exec", "playwright", "install", "chromium"], cwd="web", check=True)
    path = tmp / "browser.json"
    proc = subprocess.run(["pnpm", "exec", "playwright", "test", "--workers=3", "--reporter=list,json",
                           "--output", str(tmp / "playwright")], cwd="web",
                          env=dict(os.environ, PLAYWRIGHT_JSON_OUTPUT_FILE=str(path)))
    if path.exists():
        data = json.loads(path.read_text())
        stats = data["stats"]
        check(stage, stats["expected"], stats["unexpected"] + stats["flaky"], stats["skipped"])
    else:
        raise RuntimeError("missing Playwright results")
    proc.check_returncode()
