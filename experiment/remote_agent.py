#!/usr/bin/env python3
"""Small, state-journaled helper used by run_experiment.py on each host.

The helper is intentionally dependency-free.  It never discovers targets by
name and kills them blindly: every child is recorded with its PID, process
group, and Linux /proc start tick so cleanup cannot target a reused PID.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any


def checked_path(value: str) -> Path:
    path = Path(value).resolve()
    if not str(path).startswith("/tmp/openntpd-experiment-"):
        raise SystemExit(f"refusing path outside experiment /tmp tree: {path}")
    return path


def run(command: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(command, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, check=check)


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"version": 1, "processes": {}, "events": []}
    with path.open(encoding="utf-8") as stream:
        value = json.load(stream)
    if value.get("version") != 1:
        raise SystemExit("unsupported remote state version")
    value.setdefault("processes", {})
    value.setdefault("events", [])
    return value


def proc_start_ticks(pid: int) -> int | None:
    try:
        fields = Path(f"/proc/{pid}/stat").read_text(encoding="ascii").split()
        return int(fields[21])
    except (FileNotFoundError, PermissionError, ValueError, IndexError):
        return None


def process_matches(entry: dict[str, Any]) -> bool:
    return proc_start_ticks(int(entry["pid"])) == int(entry["start_ticks"])


def descendants(pid: int) -> list[int]:
    found: list[int] = []
    pending = [pid]
    while pending:
        parent = pending.pop()
        for child_file in Path("/proc").glob("[0-9]*/stat"):
            try:
                fields = child_file.read_text(encoding="ascii").split()
                child = int(fields[0])
                ppid = int(fields[3])
            except (OSError, ValueError, IndexError):
                continue
            if ppid == parent and child not in found:
                found.append(child)
                pending.append(child)
    return found


def stop_entry(entry: dict[str, Any], grace: float = 5.0) -> None:
    if not process_matches(entry):
        return
    pgid = int(entry["pgid"])
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + grace
    while time.monotonic() < deadline:
        if not process_matches(entry):
            return
        time.sleep(0.05)
    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def service_state(name: str) -> dict[str, str]:
    active = run(["systemctl", "is-active", name], check=False).stdout.strip()
    enabled = run(["systemctl", "is-enabled", name], check=False).stdout.strip()
    return {"active": active, "enabled": enabled}


def clock_snapshot(clockctl: Path) -> dict[str, Any]:
    result = run([str(clockctl), "snapshot"])
    return json.loads(result.stdout)


def event(state: dict[str, Any], kind: str, **values: Any) -> None:
    state["events"].append({"time_ns": time.time_ns(), "event": kind, **values})


def command_snapshot(args: argparse.Namespace) -> int:
    state_path = checked_path(args.state)
    clockctl = checked_path(args.clockctl)
    state = load_state(state_path)
    if "snapshot" in state:
        print(json.dumps(state["snapshot"], sort_keys=True))
        return 0
    services = {name: service_state(name) for name in args.service}
    qdisc = run(["tc", "-j", "qdisc", "show"], check=False)
    processes = run(["ps", "-eo", "pid,ppid,pgid,comm,args"], check=False)
    snap = {
        "captured_time_ns": time.time_ns(),
        "clock": clock_snapshot(clockctl),
        "services": services,
        "qdisc": qdisc.stdout,
        "qdisc_stderr": qdisc.stderr,
        "processes": processes.stdout,
    }
    state["snapshot"] = snap
    event(state, "snapshot")
    atomic_json(state_path, state)
    print(json.dumps(snap, sort_keys=True))
    return 0


def command_prepare(args: argparse.Namespace) -> int:
    state_path = checked_path(args.state)
    state = load_state(state_path)
    if "snapshot" not in state:
        raise SystemExit("snapshot must be taken before prepare")
    changed = state.setdefault("changed_services", [])
    for name in args.stop_service:
        original = state["snapshot"]["services"].get(name, {})
        if original.get("active") == "active":
            run(["systemctl", "stop", name])
            if name not in changed:
                changed.append(name)
            event(state, "service_stopped", service=name)
    atomic_json(state_path, state)
    return 0


def command_start(args: argparse.Namespace) -> int:
    state_path = checked_path(args.state)
    log_path = checked_path(args.log)
    cwd = checked_path(args.cwd) if args.cwd else None
    state = load_state(state_path)
    old = state["processes"].get(args.name)
    if old and process_matches(old):
        raise SystemExit(f"tracked process {args.name!r} is already running")
    if not args.command:
        raise SystemExit("start requires a command after --")
    command = list(args.command)
    if command[0] == "--":
        command.pop(0)
    if args.cpu:
        command = ["taskset", "-c", args.cpu, *command]
    environment = os.environ.copy()
    for assignment in args.env:
        if "=" not in assignment:
            raise SystemExit(f"invalid environment assignment: {assignment}")
        key, value = assignment.split("=", 1)
        environment[key] = value
    log_path.parent.mkdir(parents=True, exist_ok=True)
    stream = log_path.open("ab", buffering=0)
    try:
        process = subprocess.Popen(command, cwd=cwd, env=environment,
                                   stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT,
                                   start_new_session=True)
    finally:
        stream.close()
    ticks = None
    for _ in range(100):
        ticks = proc_start_ticks(process.pid)
        if ticks is not None:
            break
        time.sleep(0.01)
    if ticks is None:
        raise SystemExit("child exited before it could be journaled")
    entry = {
        "pid": process.pid,
        "pgid": os.getpgid(process.pid),
        "start_ticks": ticks,
        "command": command,
        "log": str(log_path),
        "started_time_ns": time.time_ns(),
    }
    state["processes"][args.name] = entry
    event(state, "process_started", name=args.name, pid=process.pid,
          command=command)
    atomic_json(state_path, state)
    print(json.dumps(entry, sort_keys=True))
    return 0


def command_stop(args: argparse.Namespace) -> int:
    state_path = checked_path(args.state)
    state = load_state(state_path)
    entry = state["processes"].get(args.name)
    if entry:
        stop_entry(entry, args.grace)
        entry["stopped_time_ns"] = time.time_ns()
        event(state, "process_stopped", name=args.name)
        atomic_json(state_path, state)
    return 0


def command_signal_child(args: argparse.Namespace) -> int:
    state_path = checked_path(args.state)
    state = load_state(state_path)
    entry = state["processes"].get(args.name)
    if not entry or not process_matches(entry):
        raise SystemExit(f"tracked process {args.name!r} is not running")
    candidates = descendants(int(entry["pid"]))
    matched: list[int] = []
    for pid in candidates:
        try:
            command = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ")
        except OSError:
            continue
        if args.match.encode() in command:
            os.kill(pid, getattr(signal, args.signal))
            matched.append(pid)
    if len(matched) != 1:
        raise SystemExit(f"expected exactly one matching child, found {matched}")
    event(state, "child_signalled", name=args.name, pid=matched[0],
          signal=args.signal)
    atomic_json(state_path, state)
    print(matched[0])
    return 0


def command_signal(args: argparse.Namespace) -> int:
    state_path = checked_path(args.state)
    state = load_state(state_path)
    entry = state["processes"].get(args.name)
    if not entry or not process_matches(entry):
        raise SystemExit(f"tracked process {args.name!r} is not running")
    signum = getattr(signal, args.signal)
    os.kill(int(entry["pid"]), signum)
    event(state, "process_signalled", name=args.name, pid=int(entry["pid"]),
          signal=args.signal)
    atomic_json(state_path, state)
    print(entry["pid"])
    return 0


def command_control(args: argparse.Namespace) -> int:
    path = checked_path(args.path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Update the existing inode: the chrooted daemon intentionally retains an
    # open descriptor so it can observe controls without pathname access.
    with path.open("w", encoding="ascii") as stream:
        stream.write(f"drop_all={1 if args.drop_all else 0}\n")
        stream.flush()
        os.fsync(stream.fileno())
    return 0


def command_clock(args: argparse.Namespace) -> int:
    clockctl = checked_path(args.clockctl)
    result = run([str(clockctl), *args.operation])
    sys.stdout.write(result.stdout)
    return 0


def command_status(args: argparse.Namespace) -> int:
    state = load_state(checked_path(args.state))
    if args.name is not None:
        entry = state["processes"].get(args.name)
        if entry is not None:
            entry["running"] = process_matches(entry)
            processes = {args.name: entry}
        else:
            processes = {}
        print(json.dumps({"processes": processes}, sort_keys=True))
        return 0
    for entry in state["processes"].values():
        entry["running"] = process_matches(entry)
    print(json.dumps(state, indent=2, sort_keys=True))
    return 0


def command_inventory(args: argparse.Namespace) -> int:
    def output(command: list[str]) -> str:
        return run(command, check=False).stdout

    interfaces: dict[str, Any] = {}
    for name in args.interface:
        base = Path("/sys/class/net") / name
        device = (base / "device").resolve() if (base / "device").exists() else None
        values: dict[str, Any] = {
            "ip_address": output(["ip", "-j", "address", "show", "dev", name]),
            "ethtool": output(["ethtool", name]),
            "ethtool_driver": output(["ethtool", "-i", name]),
            "pci_address": device.name if device else None,
        }
        for field in ("speed", "address", "operstate", "mtu"):
            try:
                values[field] = (base / field).read_text().strip()
            except OSError:
                values[field] = None
        if device:
            for field in ("numa_node", "vendor", "device"):
                try:
                    values[field] = (device / field).read_text().strip()
                except OSError:
                    values[field] = None
            values["lspci"] = output(["lspci", "-Dnn", "-s", device.name])
        interfaces[name] = values

    rdma: dict[str, Any] = {}
    for name in args.rdma_device:
        base = Path("/sys/class/infiniband") / name
        device = (base / "device").resolve() if (base / "device").exists() else None
        rdma[name] = {
            "ibv_devinfo": output(["ibv_devinfo", "-d", name]),
            "rdma_link": output(["rdma", "link", "show", name + "/1"]),
            "pci_address": device.name if device else None,
            "numa_node": ((device / "numa_node").read_text().strip()
                          if device and (device / "numa_node").exists() else None),
            "lspci": output(["lspci", "-Dnn", "-s", device.name]) if device else "",
        }

    irq_rows: list[dict[str, str]] = []
    try:
        interrupt_lines = Path("/proc/interrupts").read_text().splitlines()
    except OSError:
        interrupt_lines = []
    needles = set(args.interface) | set(args.rdma_device)
    for line in interrupt_lines:
        if not any(needle in line for needle in needles):
            continue
        irq = line.split(":", 1)[0].strip()
        try:
            affinity = Path(f"/proc/irq/{irq}/smp_affinity_list").read_text().strip()
        except OSError:
            affinity = ""
        irq_rows.append({"irq": irq, "affinity": affinity, "line": line.strip()})
    # mlx5 completion-vector names do not necessarily contain the netdev or
    # RDMA device name.  Enumerate every MSI/MSI-X vector from the configured
    # interfaces' PCI functions so relevant IRQ affinity is never omitted.
    known_irqs = {row["irq"] for row in irq_rows}
    for interface_name, values in interfaces.items():
        pci_address = values.get("pci_address")
        if not pci_address:
            continue
        irq_directory = Path("/sys/bus/pci/devices") / pci_address / "msi_irqs"
        try:
            irq_paths = sorted(irq_directory.iterdir(), key=lambda path: int(path.name))
        except OSError:
            irq_paths = []
        for irq_path in irq_paths:
            irq = irq_path.name
            if irq in known_irqs:
                continue
            try:
                affinity = Path(
                    f"/proc/irq/{irq}/smp_affinity_list").read_text().strip()
            except OSError:
                affinity = ""
            line = next((item.strip() for item in interrupt_lines
                         if item.split(":", 1)[0].strip() == irq), "")
            irq_rows.append({"irq": irq, "affinity": affinity,
                             "line": line, "interface": interface_name,
                             "pci_address": pci_address})
            known_irqs.add(irq)

    sysctls = {}
    for name in ("net.core.rmem_max", "net.core.wmem_max",
                 "net.core.netdev_max_backlog", "kernel.sched_rt_runtime_us",
                 "kernel.numa_balancing"):
        sysctls[name] = output(["sysctl", "-n", name]).strip()
    libraries = {
        "libibverbs": output(["pkg-config", "--modversion", "libibverbs"]).strip(),
        "rdma_core_packages": output([
            "dpkg-query", "-W", "-f=${Package} ${Version}\\n",
            "libibverbs1", "libibverbs-dev", "rdma-core", "perftest"
        ]),
        "iperf3": output(["iperf3", "--version"]),
        "stress_ng": output(["stress-ng", "--version"]),
    }
    result = {
        "captured_time_ns": time.time_ns(),
        "hostname": output(["hostname"]).strip(),
        "kernel": output(["uname", "-a"]).strip(),
        "cpu": output(["lscpu", "-J"]),
        "numa": output(["numactl", "--hardware"]),
        "interfaces": interfaces,
        "routes": output(["ip", "-j", "route", "show"]),
        "rdma": rdma,
        "rdma_devices": output(["ibv_devices"]),
        "rdma_links": output(["rdma", "link", "show"]),
        "rdma_resources": output(["rdma", "resource", "show"]),
        "irq_affinity": irq_rows,
        "sysctls": sysctls,
        "clock_services": {name: service_state(name) for name in args.service},
        "clock": clock_snapshot(checked_path(args.clockctl)),
        "libraries": libraries,
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


def command_restore(args: argparse.Namespace) -> int:
    state_path = checked_path(args.state)
    clockctl = checked_path(args.clockctl)
    state = load_state(state_path)
    errors: list[str] = []
    for name, entry in reversed(list(state["processes"].items())):
        try:
            stop_entry(entry, args.grace)
            event(state, "cleanup_process", name=name)
        except Exception as exc:  # cleanup must continue
            errors.append(f"stop {name}: {exc}")
    snap = state.get("snapshot", {})
    clock = snap.get("clock")
    if clock and not args.skip_clock:
        try:
            # A pending offset captured before a multi-hour invocation is
            # transient state: in the counterfactual no-experiment timeline
            # it would already have completed.  Cancel experiment slews and
            # restore the saved frequency/time; the restored clock service
            # then resumes normal discipline without replaying a stale slew.
            run([str(clockctl), "clear-offset"])
            run([str(clockctl), "set-frequency-scaled",
                 str(clock["frequency_scaled_ppm"])])
            run([str(clockctl), "restore-time", str(clock["realtime_ns"]),
                 str(clock["monotonic_ns"])])
            event(state, "clock_restored")
        except Exception as exc:
            errors.append(f"restore clock: {exc}")
    for name in state.get("changed_services", []):
        try:
            original = snap.get("services", {}).get(name, {})
            if original.get("active") == "active":
                run(["systemctl", "start", name])
            else:
                run(["systemctl", "stop", name])
            event(state, "service_restored", service=name,
                  active=original.get("active"))
        except Exception as exc:
            errors.append(f"restore service {name}: {exc}")
    state["restored"] = not errors
    state["restore_errors"] = errors
    event(state, "restore_complete", errors=errors)
    atomic_json(state_path, state)
    if errors:
        print(json.dumps(errors), file=sys.stderr)
        return 1
    return 0


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser()
    sub = top.add_subparsers(dest="subcommand", required=True)

    p = sub.add_parser("snapshot")
    p.add_argument("--state", required=True)
    p.add_argument("--clockctl", required=True)
    p.add_argument("--service", action="append", default=[])
    p.set_defaults(function=command_snapshot)

    p = sub.add_parser("prepare")
    p.add_argument("--state", required=True)
    p.add_argument("--stop-service", action="append", default=[])
    p.set_defaults(function=command_prepare)

    p = sub.add_parser("start")
    p.add_argument("--state", required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--cwd")
    p.add_argument("--cpu")
    p.add_argument("--env", action="append", default=[])
    p.add_argument("command", nargs=argparse.REMAINDER)
    p.set_defaults(function=command_start)

    p = sub.add_parser("stop")
    p.add_argument("--state", required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--grace", type=float, default=5.0)
    p.set_defaults(function=command_stop)

    p = sub.add_parser("signal-child")
    p.add_argument("--state", required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--match", default="ntp_main")
    p.add_argument("--signal", default="SIGUSR1")
    p.set_defaults(function=command_signal_child)

    p = sub.add_parser("signal")
    p.add_argument("--state", required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--signal", default="SIGUSR1")
    p.set_defaults(function=command_signal)

    p = sub.add_parser("control")
    p.add_argument("--path", required=True)
    p.add_argument("--drop-all", action="store_true")
    p.set_defaults(function=command_control)

    p = sub.add_parser("clock")
    p.add_argument("--clockctl", required=True)
    p.add_argument("operation", nargs=argparse.REMAINDER)
    p.set_defaults(function=command_clock)

    p = sub.add_parser("status")
    p.add_argument("--state", required=True)
    p.add_argument("--name")
    p.set_defaults(function=command_status)

    p = sub.add_parser("inventory")
    p.add_argument("--clockctl", required=True)
    p.add_argument("--interface", action="append", default=[])
    p.add_argument("--rdma-device", action="append", default=[])
    p.add_argument("--service", action="append", default=[])
    p.set_defaults(function=command_inventory)

    p = sub.add_parser("restore")
    p.add_argument("--state", required=True)
    p.add_argument("--clockctl", required=True)
    p.add_argument("--grace", type=float, default=5.0)
    p.add_argument("--skip-clock", action="store_true")
    p.set_defaults(function=command_restore)
    return top


def main() -> int:
    args = parser().parse_args()
    return int(args.function(args))


if __name__ == "__main__":
    raise SystemExit(main())
