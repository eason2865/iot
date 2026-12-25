#!/usr/bin/env python3
"""Local and CI test entry points. Run from the repository root."""
import argparse
from collections import deque
import json
from contextlib import ExitStack, nullcontext
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

import frontend
import results
import selection
from services import middleware


def managed_env(target="unit"):
    # A nonempty value also overrides a persistent "go env -w GOFLAGS=...".
    env = dict(os.environ, GOFLAGS="-mod=readonly")
    overrides = {"NODE_OPTIONS", "NPM_CONFIG_NODE_OPTIONS", "PWDEBUG", "PLAYWRIGHT_TEST_BASE_URL",
                 "PLAYWRIGHT_LAST_RUN_OUTPUT_FILE", "COMPOSE_FILE", "COMPOSE_PROJECT_NAME",
                 "COMPOSE_PROFILES", "COMPOSE_ENV_FILES"}
    ci_services = {"IOT_POSTGRES_TEST_DSN", "IOT_ACK_TEST_BROKER",
                   "IOT_TDENGINE_TEST_DSN", "IOT_KAFKA_TEST_BROKERS"}
    for key in list(env):
        if key.upper() in overrides or key.startswith(("NODE_TEST_", "PW_TEST_", "PWTEST_", "PLAYWRIGHT_JSON_")):
            env.pop(key)
        elif key.startswith("IOT_") and any(part in key for part in ("TEST", "E2E", "COLD_START")):
            # Only CI uses pre-provisioned test services.
            if target not in ("ci", "ci-special") or key not in ci_services:
                env.pop(key)
    return env


def go_suite(stage, mode, env, tmp):
    args = ["go", "test", "-json", "-count=1"]
    if mode == "race":
        args.extend(["-race", "-timeout=20m"])
    found = selection.discover(args, env)
    excluded = selection.exclusions(mode == "unit")
    expected = found - excluded
    stage["excluded"] = len(found & excluded)
    if mode != "unit":
        expected.update(selection.cases(selection.REQUIRED))
    log = tmp / (mode + ".jsonl")
    with log.open("w") as output:
        for packages, skipped in selection.batches(found, excluded):
            filters = ["-skip", "^(" + "|".join(sorted(skipped)) + ")$"] if skipped else []
            status = subprocess.run(args + filters + packages, env=env, stdout=output).returncode
            if status:
                break
    if status:
        with log.open() as lines:
            for line in deque((json.loads(line).get("Output", "") for line in lines), maxlen=90):
                print(line, end="", file=sys.stderr)
    with log.open() as lines:
        results.verify(stage, [lines], expected, exact=True)
    if status:
        raise RuntimeError(f"go test exited {status}")


def external(stage, script, required, env, tmp):
    directory = tmp / stage["name"]
    directory.mkdir()
    status = subprocess.run([script], env=dict(env, IOT_TEST_EVENTS=str(directory))).returncode
    with ExitStack() as stack:
        streams = [stack.enter_context(p.open()) for p in sorted(directory.glob("*.jsonl"))]
        results.verify(stage, streams, selection.cases(required))
    if status:
        raise RuntimeError(f"{script} exited {status}")


def run(target, summary, tmp, env):
    def step(name, task):
        print(f"==> {name}", flush=True)
        stage = dict(name=name, status="FAIL")
        summary["stages"].append(stage)
        task(stage)
        stage["status"] = "PASS"
        print(results.render(dict(target=target, status="running", stages=[stage])), flush=True)
        results.save(summary)

    def command(name, *args):
        step(name, lambda _: subprocess.run(args, check=True, env=env))

    if target in ("unit", "all", "ci"):
        command("test tooling", "python3", "-B", "-m", "unittest", "discover", "-s", "scripts/tests")
    if target == "unit":
        step("unit", lambda stage: go_suite(stage, "unit", env, tmp))
        return
    if target in ("integration", "race", "all", "ci"):
        # CI provisions the same dependencies as service containers.
        services = nullcontext({}) if target == "ci" else middleware(env)
        with services as endpoints:
            base_env = env.copy()
            env.update(endpoints)
            for mode in ("integration", "race"):
                if target == mode or target in ("all", "ci"):
                    step(mode, lambda stage: go_suite(stage, mode, env, tmp))
        env = base_env
    if target in ("integration", "all", "ci-special"):
        step("kafka-auth", lambda stage: external(stage, "scripts/test-kafka-auth.sh", selection.SECURE, env, tmp))
        # CI has live service containers. Local archive cases run in the E2E stack.
        storage = selection.STORAGE.copy()
        if target == "ci-special":
            storage["internal/pipeline"] = selection.RELEASE["internal/pipeline"]
            if env.get("GITHUB_EVENT_NAME") != "push":
                del storage["internal/console"]
        storage_env = dict(env, TEST_ARCHIVE=storage.get("internal/pipeline", ""),
                           TEST_FIRMWARE=storage.get("internal/console", ""))
        step("storage", lambda stage: external(stage, "scripts/tests/storage.sh", storage, storage_env, tmp))
    if target in ("all", "ci-special"):
        command("Kafka monitoring", "ruby", "scripts/tests/kafka_alerts.rb")
    if target == "all":
        command("format", "make", "fmt-check")
        command("domain dependencies", "scripts/check-domain-deps.sh")
        command("vet", "go", "vet", "./...")
        command("helm", "scripts/tests/helm.sh")
    if target in ("all", "e2e"):
        step("e2e", lambda stage: external(stage, "scripts/tests/release.sh", selection.RELEASE, env, tmp))
    # The release stage above already builds the console for "all".
    # A standalone run must never rely on an existing Vite output directory.
    if target == "frontend":
        command("frontend build", "make", "web-build")
    if target in ("all", "frontend", "frontend-unit"):
        command("Node reporter", "python3", "-B", "scripts/tests/node_contract.py")
        step("frontend unit", lambda stage: frontend.unit(stage, env))
    if target in ("all", "frontend"):
        step("browser", lambda stage: frontend.browser(stage, tmp, env))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("target", choices=["unit", "integration", "e2e", "race", "all", "report", "ci", "ci-special", "frontend", "frontend-unit"])
    target = parser.parse_args().target
    if target == "report":
        print(results.latest())
        return 0
    started = time.monotonic()
    env = managed_env(target)
    summary = results.start(target, env)
    results.save(summary)
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        with tempfile.TemporaryDirectory(prefix="iot-tests-") as directory:
            run(target, summary, Path(directory), env)
        summary["status"] = "PASS"
    except KeyboardInterrupt:
        summary["status"] = "INTERRUPTED"
        summary["error"] = "interrupted"
    except Exception as exc:
        summary["status"] = "FAIL"
        summary["error"] = str(exc) or type(exc).__name__
    finally:
        summary["elapsed"] = time.monotonic() - started
        summary["changed"] = results.revision() != summary["revision"]
        if summary["changed"] and summary["status"] == "PASS":
            summary["status"] = "STALE"
            summary["error"] = "Checkout changed during verification. Rerun on a stable revision."
        results.save(summary)
        report = results.render(summary)
        print(report)
        if os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
                print("```\n" + report + "\n```", file=stream)
    return int(summary["status"] != "PASS")


if __name__ == "__main__":
    sys.exit(main())
