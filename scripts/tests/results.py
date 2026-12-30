"""Keep only counts and diagnostics. Raw output lives in the temporary run directory."""
import hashlib
import json
import os
import re
import subprocess
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

# Do not store test logs, connection strings or generated reports in the checkout.
_cache = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "iot-tests"
_checkout = _cache / hashlib.sha256(os.fsencode(Path.cwd())).hexdigest()[:16]


def version(*args, env=None):
    try:
        return subprocess.check_output(args, env=env, stderr=subprocess.DEVNULL, text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def revision():
    head = version("git", "rev-parse", "HEAD")
    if not head:
        return dict(head="unknown", dirty=None, tag="")
    state = dict(head=head, tag=version("git", "describe", "--tags", "--exact-match", "HEAD"),
                 dirty=bool(version("git", "status", "--porcelain")))
    if state["dirty"]:
        digest = hashlib.sha256(subprocess.check_output(["git", "diff", "--no-ext-diff", "--binary", "HEAD"]))
        for name in subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard", "-z"]).split(b"\0"):
            if name:
                digest.update(name + b"\0")
                path = Path(os.fsdecode(name))
                if path.is_symlink():
                    digest.update(os.readlink(name))
                elif path.is_file():
                    with path.open("rb") as stream:
                        for chunk in iter(lambda: stream.read(65536), b""):
                            digest.update(chunk)
        state["changes"] = digest.hexdigest()
    return state


def start(target, env=None):
    tools = {"Go": version("go", "env", "GOVERSION", env=env), "Node": version("node", "--version", env=env)}
    if target not in ("unit", "frontend", "frontend-unit"):
        source = ".github/workflows/ci.yml" if target.startswith("ci") else "deploy/e2e/compose.yml"
        manifests = Path(source).read_text()
        if not target.startswith("ci"):
            manifests += Path("db/compose.yml").read_text()
        if target in ("all", "integration", "ci-special"):
            manifests += Path("monitoring/ota/compose.yml").read_text()
        if target in ("all", "ci-special"):
            manifests += "\n".join(line for line in Path("monitoring/docker-compose.yml").read_text().splitlines()
                                   if "image: prom/prometheus:" in line)
        tools["pinned images"] = ", ".join(sorted(set(re.findall(
            r"^\s*image:\s+([^\s@]+)@sha256:", manifests, re.M))))
    return dict(target=target, status="RUNNING", stages=[], revision=revision(), tools=tools,
                started=datetime.now(timezone.utc).isoformat(timespec="seconds"))


def save(summary):
    _checkout.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=_checkout, delete=False) as f:
        json.dump(summary, f)
    os.replace(f.name, _checkout / (summary["target"] + ".json"))


def render(summary):
    lines = [f"{summary['target']}: {summary['status']}"]
    if "revision" in summary:
        rev = summary["revision"]
        state = {True: "dirty", False: "clean", None: "unknown"}[rev["dirty"]]
        lines.append(f"  {rev['head']} tag={rev['tag'] or '-'} {state} "
                     f"{summary['started']} elapsed={summary.get('elapsed', 0):.2f}s")
        lines.append("  " + " ".join(f"{k}={v or 'unknown'}" for k, v in summary["tools"].items()))
    for stage in summary["stages"]:
        lines.append(f"  {stage['name']}: {stage['status']}")
        if "expected" in stage:
            lines.append(f"    test coverage: {stage['matched']}/{stage['expected']}")
        if stage.get("excluded"):
            lines.append(f"    {stage['excluded']} tests assigned to other stages (not skips)")
        for level in ("top", "sub"):
            if level in stage:
                c = Counter(stage[level])
                lines.append(f"    {level}: {c['pass']} passed, {c['fail']} failed, {c['skip']} skipped")
        lines.extend("    " + reason for reason in stage.get("issues", []))
    if summary.get("changed") and summary["status"] != "STALE":
        lines.append("  checkout changed during verification")
    if summary.get("error"):
        lines.append(summary["error"])
    return "\n".join(lines)


def latest():
    paths = sorted(_checkout.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not paths:
        raise SystemExit("No test run recorded for this checkout. Run make test first.")
    current = revision()
    reports = []
    for path in paths:
        summary = json.loads(path.read_text())
        if summary["status"] != "STALE" and (
                current["dirty"] is None or current != summary["revision"] or summary.get("changed")):
            summary["status"] = f"STALE (previously {summary['status']})"
        reports.append(render(summary))
    return f"Current HEAD: {current['head']}\n" + "\n".join(reports)


def verify(stage, streams, required, *, exact=False):
    counts = {"top": Counter(), "sub": Counter()}
    passed, issues, last = set(), [], {}
    for stream in streams:
        for line in stream:
            event = json.loads(line)
            test, action = event.get("Test"), event["Action"]
            pkg = event.get("Package", "")
            if not test:  # Packages without tests also emit 'skip'.
                if action in ("fail", "build-fail"):
                    issues.append("package failed: " + pkg)
                continue
            key = (pkg, test)
            if action == "output":
                msg = event["Output"].strip()
                if msg and not msg.startswith(("--- ", "=== ")):
                    last[key] = msg
            elif action in ("pass", "fail", "skip"):
                counts["sub" if "/" in test else "top"][action] += 1
                if action == "pass":
                    passed.add(key)
                else:
                    issues.append(f"{action}: {pkg}.{test}: {last.get(key, 'no diagnostic')[:400]}")
                last.pop(key, None)
    if exact:
        actual = {key for key in passed if "/" not in key[1]}
        stage.update(expected=len(required), matched=len(actual & required))
        issues.extend(f"unexpected PASS: {pkg}.{test}" for pkg, test in sorted(actual - required))
    issues.extend(f"missing PASS: {pkg}.{test}" for pkg, test in sorted(required - passed))
    if not sum(counts["top"].values()):
        issues.append("no top-level test executed")
    stage.update(counts, issues=issues)
    if issues:
        raise RuntimeError("test coverage check failed")
