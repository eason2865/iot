"""Keep only counts and diagnostics. Raw output lives in the temporary run directory."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
from collections import Counter

# Do not store test logs, connection strings or generated reports in the checkout.
_cache = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "iot-tests"
_latest = _cache / (hashlib.sha256(os.fsencode(Path.cwd())).hexdigest()[:16] + ".json")


def save(summary):
    _cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=_cache, delete=False) as f:
        json.dump(summary, f)
    os.replace(f.name, _latest)


def render(summary):
    lines = [f"{summary['target']}: {summary['status']}"]
    for stage in summary["stages"]:
        lines.append(f"  {stage['name']}: {stage['status']}")
        if stage.get("excluded"):
            lines.append(f"    {stage['excluded']} test names assigned to other stages (not skips)")
        for level in ("top", "sub"):
            if level in stage:
                c = Counter(stage[level])
                lines.append(f"    {level}: {c['pass']} passed, {c['fail']} failed, {c['skip']} skipped")
        lines.extend("    " + reason for reason in stage.get("issues", []))
    if summary.get("error"):
        lines.append(summary["error"])
    return "\n".join(lines)


def latest():
    if not _latest.is_file():
        raise SystemExit("No test run recorded for this checkout. Run make test first.")
    return render(json.loads(_latest.read_text()))


def verify(stage, streams, required):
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
    issues.extend(f"missing PASS: {pkg}.{test}" for pkg, test in sorted(required - passed))
    if not sum(counts["top"].values()):
        issues.append("no top-level test executed")
    stage.update(counts, issues=issues)
    if issues:
        raise RuntimeError("test coverage check failed")
