#!/usr/bin/env python3
"""Record clock, CPU, memory, network, and process-placement state as JSONL."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import time


def read(path: str) -> str:
    try:
        return Path(path).read_text().strip()
    except OSError as exc:
        return f"ERROR: {exc}"


def clock(clockctl: str) -> dict:
    result = subprocess.run([clockctl, "snapshot"], text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode:
        return {"error": result.stderr.strip(), "returncode": result.returncode}
    return json.loads(result.stdout)


def process(pid: int | None) -> dict | None:
    if pid is None:
        return None
    try:
        return {
            "pid": pid,
            "affinity": sorted(os.sched_getaffinity(pid)),
            "stat": read(f"/proc/{pid}/stat"),
            "status": read(f"/proc/{pid}/status"),
        }
    except (ProcessLookupError, PermissionError) as exc:
        return {"pid": pid, "error": str(exc)}


def tracked_pid(state_path: str | None, process_name: str | None,
                fallback: int | None) -> int | None:
    if not state_path or not process_name:
        return fallback
    try:
        state = json.loads(Path(state_path).read_text(encoding="utf-8"))
        return int(state["processes"][process_name]["pid"])
    except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError):
        return fallback


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--clockctl", required=True)
    parser.add_argument("--interface", required=True)
    parser.add_argument("--duration", type=float, required=True)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--pid", type=int)
    parser.add_argument("--agent-state")
    parser.add_argument("--process-name")
    args = parser.parse_args()

    deadline = time.monotonic() + args.duration
    with open(args.output, "a", encoding="utf-8", buffering=1) as stream:
        while time.monotonic() < deadline:
            record = {
                "observation_time_unix_ns": time.time_ns(),
                "monotonic_ns": time.monotonic_ns(),
                "clock": clock(args.clockctl),
                "loadavg": read("/proc/loadavg"),
                "proc_stat": read("/proc/stat"),
                "meminfo": read("/proc/meminfo"),
                "vmstat": read("/proc/vmstat"),
                "netdev": read(f"/sys/class/net/{args.interface}/statistics/rx_bytes")
                    + " " + read(f"/sys/class/net/{args.interface}/statistics/tx_bytes")
                    + " " + read(f"/sys/class/net/{args.interface}/statistics/rx_packets")
                    + " " + read(f"/sys/class/net/{args.interface}/statistics/tx_packets")
                    + " " + read(f"/sys/class/net/{args.interface}/statistics/rx_dropped")
                    + " " + read(f"/sys/class/net/{args.interface}/statistics/tx_dropped"),
                "process": process(tracked_pid(
                    args.agent_state, args.process_name, args.pid)),
            }
            stream.write(json.dumps(record, separators=(",", ":")) + "\n")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(args.interval, remaining))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
