"""Limit the lifetime of a capacity probe, including Docker CLI plugins."""
import os
import signal
import subprocess
import sys


def run(seconds, args):
    process = subprocess.Popen(args, start_new_session=True)
    try:
        return process.wait(timeout=seconds)
    except subprocess.TimeoutExpired:
        print(f"probe timeout after {seconds}s: {args[0]}", file=sys.stderr)
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        return 124


if __name__ == "__main__":
    sys.exit(run(float(sys.argv[1]), sys.argv[2:]))
