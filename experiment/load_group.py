#!/usr/bin/env python3
"""Start and supervise a group of contention-generator processes."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any


stopping = False


def handle_signal(_signum: int, _frame: Any) -> None:
    global stopping
    stopping = True


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spec", required=True)
    args = parser.parse_args()
    spec = json.loads(Path(args.spec).read_text(encoding="utf-8"))
    jobs = spec.get("jobs", [])
    if not jobs:
        raise SystemExit("load group contains no jobs")

    old_handlers = {
        signum: signal.signal(signum, handle_signal)
        for signum in (signal.SIGINT, signal.SIGTERM)
    }
    children: list[tuple[dict[str, Any], subprocess.Popen[bytes], Any]] = []
    try:
        for job in jobs:
            log_path = Path(job["log"])
            log_path.parent.mkdir(parents=True, exist_ok=True)
            stream = log_path.open("ab", buffering=0)
            command = ["taskset", "-c", str(job["cpu"]),
                       *[str(value) for value in job["command"]]]
            try:
                child = subprocess.Popen(
                    command, stdin=subprocess.DEVNULL, stdout=stream,
                    stderr=subprocess.STDOUT)
            except Exception:
                stream.close()
                raise
            children.append((job, child, stream))

        terminate_at: float | None = None
        while any(child.poll() is None for _, child, _ in children):
            if stopping and terminate_at is None:
                terminate_at = time.monotonic() + 2.0
                for _, child, _ in children:
                    if child.poll() is None:
                        child.terminate()
            if terminate_at is not None and time.monotonic() >= terminate_at:
                for _, child, _ in children:
                    if child.poll() is None:
                        child.kill()
                terminate_at = None
            time.sleep(0.05)

        results = [{"log": job["log"], "returncode": child.returncode,
                    "command": job["command"], "cpu": job["cpu"]}
                   for job, child, _ in children]
        print(json.dumps({"jobs": results}, separators=(",", ":")), flush=True)
        return 0 if not stopping and all(
            child.returncode == 0 for _, child, _ in children) else 1
    finally:
        for _, child, stream in children:
            if child.poll() is None:
                child.kill()
                child.wait()
            stream.close()
        for signum, handler in old_handlers.items():
            signal.signal(signum, handler)


if __name__ == "__main__":
    raise SystemExit(main())
