#!/usr/bin/env python3
"""Run the four-path OpenNTPD transport experiment on two SSH hosts.

The runner uses only the Python standard library.  Every state-changing remote
operation is journaled by experiment/remote_agent.py, and cleanup runs on
normal completion, exceptions, Ctrl-C, and failed SSH commands.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import datetime as dt
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Iterable

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 compatibility
    import tomli as tomllib  # type: ignore


ROOT = Path(__file__).resolve().parent
TRANSPORTS = ("udp10", "udp100", "uudp100", "ib40")
TESTS = (
    "free-running-noise",
    "steady-state",
    "cpu-contention",
    "network-contention",
    "directional-load",
    "burst-interference",
    "clock-offset-recovery",
    "frequency-error-recovery",
    "packet-loss",
    "failure-recovery",
)

FATAL_TRANSPORT_EVENTS = frozenset({
    "socket_error", "peer_unreachable", "send_error", "post_send_error",
    "send_ring_overrun", "short_receive", "malformed_frame",
    "cq_event_error", "cq_rearm_error", "cq_poll_error",
    "completion_failure", "receive_repost_error", "qp_recovery_failed",
})


class ExperimentError(RuntimeError):
    pass


class InfrastructureFailure(ExperimentError):
    pass


class TopologyFailure(ExperimentError):
    pass


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def atomic_json(path: Path, value: Any) -> None:
    temporary = path.with_suffix(path.suffix + ".new")
    path.parent.mkdir(parents=True, exist_ok=True)
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def source_digest() -> str:
    digest = hashlib.sha256()
    excluded = {"results", "autom4te.cache", ".git", "__pycache__"}
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file() or any(part in excluded for part in path.parts):
            continue
        relative = path.relative_to(ROOT).as_posix()
        digest.update(relative.encode() + b"\0")
        digest.update(path.read_bytes())
    return digest.hexdigest()


def classify_transport_events(metadata: dict[str, Any],
                              events: list[dict[str, Any]]) -> tuple[
                                  list[dict[str, Any]], list[dict[str, Any]]]:
    """Partition expected injected-failure events from fatal backend errors."""
    expected: list[dict[str, Any]] = []
    fatal: list[dict[str, Any]] = []
    for row in events:
        if row.get("event") not in FATAL_TRANSPORT_EVENTS:
            continue
        if (metadata.get("failure_injection") == "server-restart"
                and row.get("source_role") == "client"
                and row.get("backend") == "udp"
                and row.get("event") == "peer_unreachable"):
            expected.append(row)
        else:
            fatal.append(row)
    return expected, fatal


@dataclass
class Completed:
    stdout: str
    stderr: str
    returncode: int
    command: list[str]


class CommandLogger:
    def __init__(self, path: Path, verbose: bool):
        self.path = path
        self.verbose = verbose
        self.lock = threading.Lock()

    def record(self, host: str, command: list[str], result: subprocess.CompletedProcess[str]) -> None:
        entry = {
            "time": utc_now(),
            "host": host,
            "command": command,
            "returncode": result.returncode,
            "stdout": result.stdout,
            "stderr": result.stderr,
        }
        with self.lock, self.path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(entry, separators=(",", ":")) + "\n")
        if self.verbose:
            print(f"[{host}] {shlex.join(command)}", file=sys.stderr)
            if result.stdout:
                print(result.stdout.rstrip(), file=sys.stderr)
            if result.stderr:
                print(result.stderr.rstrip(), file=sys.stderr)


@dataclass
class Host:
    key: str
    config: dict[str, Any]
    work: str
    command_log: CommandLogger

    @property
    def ssh(self) -> str:
        return str(self.config["ssh"])

    def ssh_options(self, *, direct: bool = False) -> list[str]:
        options: list[str] = []
        if direct:
            options += ["-S", "none"]
        if self.config.get("ssh_jump"):
            options += ["-J", str(self.config["ssh_jump"])]
        if self.config.get("ssh_hostname"):
            options += ["-o", f"HostName={self.config['ssh_hostname']}"]
        if self.config.get("ssh_host_key_alias"):
            options += ["-o", f"HostKeyAlias={self.config['ssh_host_key_alias']}"]
        options += ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]
        return options

    @property
    def state_path(self) -> str:
        return f"{self.work}/agent-state.json"

    @property
    def clockctl(self) -> str:
        return f"{self.work}/bin/clockctl"

    @property
    def agent_path(self) -> str:
        return f"{self.work}/source/experiment/remote_agent.py"

    @property
    def sampler_path(self) -> str:
        return f"{self.work}/source/experiment/system_sampler.py"

    @property
    def load_group_path(self) -> str:
        return f"{self.work}/source/experiment/load_group.py"

    @property
    def binary(self) -> str:
        return f"{self.work}/build/src/ntpd"

    def run(self, remote_command: list[str], *, sudo: bool = False,
            check: bool = True, timeout: float | None = 120,
            retry_safe: bool = False) -> Completed:
        command = (["sudo", "-n"] if sudo else []) + remote_command
        attempts = 3
        result: subprocess.CompletedProcess[str] | None = None
        last_error: Exception | None = None
        for attempt in range(attempts):
            # Bypass a stale user ControlPath after the first attempt.  The
            # configured numeric HostName avoids depending on local DNS while
            # HostKeyAlias retains strict verification against the named host.
            ssh_command = ["ssh", *self.ssh_options(direct=bool(attempt)),
                           self.ssh, shlex.join(command)]
            try:
                result = subprocess.run(
                    ssh_command, text=True, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, timeout=timeout)
            except (subprocess.TimeoutExpired, OSError) as exc:
                last_error = exc
                failed = subprocess.CompletedProcess(
                    ssh_command, 124, getattr(exc, "stdout", "") or "",
                    str(exc))
                self.command_log.record(self.ssh, command, failed)
                # An OSError means the local ssh process did not start.  A
                # timeout is ambiguous and is retried only for operations the
                # caller has declared read-only or idempotent.
                if attempt + 1 < attempts and (
                        isinstance(exc, OSError) or retry_safe):
                    time.sleep(1.0)
                    continue
                raise InfrastructureFailure(
                    f"SSH command failed on {self.ssh}: {exc}") from exc
            self.command_log.record(self.ssh, command, result)
            preconnect_failure = any(fragment in result.stderr for fragment in (
                "Could not resolve hostname",
                "Connection refused",
                "No route to host",
                "Network is unreachable",
            ))
            # The listed errors occur before a remote command can start, so a
            # retry is safe even for state-changing operations.  Other SSH
            # failures are retried only when the caller explicitly says the
            # operation can be repeated.
            if (result.returncode == 255 and attempt + 1 < attempts and
                    (retry_safe or preconnect_failure)):
                time.sleep(1.0)
                continue
            break
        if result is None:
            raise InfrastructureFailure(
                f"SSH command failed on {self.ssh}: {last_error}")
        if check and result.returncode:
            raise InfrastructureFailure(
                f"command failed on {self.ssh} ({result.returncode}): "
                f"{shlex.join(command)}\n{result.stderr.strip()}")
        return Completed(result.stdout, result.stderr, result.returncode, command)

    def agent(self, subcommand: str, arguments: list[str], *, check: bool = True,
              timeout: float | None = 120,
              retry_safe: bool = False) -> Completed:
        return self.run(["python3", self.agent_path, subcommand, *arguments],
                        sudo=True, check=check, timeout=timeout,
                        retry_safe=retry_safe)

    def clock_snapshot(self, *, timeout: float = 20) -> dict[str, Any]:
        """Read the clock through a fresh SSH connection if a mux is stale."""
        result = self.agent(
            "clock", ["--clockctl", self.clockctl, "snapshot"],
            timeout=timeout, retry_safe=True)
        return json.loads(result.stdout)

    def _run_rsync(self, command: list[str]) -> subprocess.CompletedProcess[str]:
        primary = list(command)
        primary[1:1] = ["-e", shlex.join(["ssh", *self.ssh_options()])]
        result = subprocess.run(primary, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)
        self.command_log.record(self.ssh, primary, result)
        if result.returncode:
            retry = list(command)
            retry[1:1] = [
                "-e", shlex.join(["ssh", *self.ssh_options(direct=True)])]
            time.sleep(1.0)
            result = subprocess.run(retry, text=True, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE)
            self.command_log.record(self.ssh, retry, result)
        return result

    def rsync_to(self, source: Path, destination: str, *, recursive: bool = False) -> None:
        command = ["rsync", "-a"]
        if not recursive and source.is_file():
            command.append(str(source))
        else:
            command.append(str(source) + ("/" if source.is_dir() else ""))
        command.append(f"{self.ssh}:{destination}")
        result = self._run_rsync(command)
        if result.returncode:
            raise InfrastructureFailure(f"rsync to {self.ssh} failed: {result.stderr}")

    def rsync_from(self, source: str, destination: Path) -> None:
        destination.mkdir(parents=True, exist_ok=True)
        command = ["rsync", "-a", f"{self.ssh}:{source}", str(destination)]
        result = self._run_rsync(command)
        if result.returncode:
            raise InfrastructureFailure(f"rsync from {self.ssh} failed: {result.stderr}")

    def sync_source(self) -> None:
        command = ["rsync", "-a", "--exclude", ".git", "--exclude", "results",
                   "--exclude", "autom4te.cache", "--exclude", "*.o",
                   "--exclude", ".deps", str(ROOT) + "/", f"{self.ssh}:{self.work}/source/"]
        result = self._run_rsync(command)
        if result.returncode:
            raise InfrastructureFailure(f"source sync to {self.ssh} failed: {result.stderr}")


@dataclass
class Condition:
    test: str
    name: str
    duration: int
    discipline: bool = True
    load: dict[str, Any] | None = None
    clock_offset: float | None = None
    frequency_ppm: float | None = None
    drop_percent: float = 0.0
    burst_drop: bool = False
    failure: str | None = None


def conditions_for(test: str, config: dict[str, Any]) -> list[Condition]:
    duration = config["durations"]
    load = config["network_load"]
    if test == "free-running-noise":
        return [Condition(test, "free-running", int(duration["free_running"]),
                          discipline=False)]
    if test == "steady-state":
        return [Condition(test, "settled", int(duration["steady_state"]))]
    if test == "cpu-contention":
        seconds = int(duration["cpu_contention"])
        return [
            Condition(test, "idle", seconds),
            Condition(test, "unrelated-cores", seconds,
                      load={"kind": "cpu", "placement": "unrelated"}),
            Condition(test, "nic-numa-cpu-memory", seconds,
                      load={"kind": "cpu", "placement": "nic-numa"}),
        ]
    if test == "network-contention":
        result = []
        seconds = int(duration["network_contention"])
        for mode in ("bandwidth", "pps"):
            for level in load["levels_percent"]:
                result.append(Condition(test, f"{mode}-{level}pct", seconds,
                    load={"kind": "network", "mode": mode,
                          "level": int(level), "direction": "bidirectional"}))
        return result
    if test == "directional-load":
        seconds = int(duration["directional_load"])
        return [Condition(test, direction, seconds,
                          load={"kind": "network", "mode": "bandwidth",
                                "level": 90, "direction": direction})
                for direction in ("reference-to-client", "client-to-reference",
                                  "bidirectional")]
    if test == "burst-interference":
        return [Condition(test, "repeated-bursts", int(duration["burst_interference"]),
                          load={"kind": "bursts", "mode": "bandwidth", "level": 90,
                                "direction": "bidirectional"})]
    if test == "clock-offset-recovery":
        seconds = int(duration["clock_offset_recovery"])
        clocks = config["clock_tests"]
        return [
            Condition(test, "modest-slew", seconds,
                      clock_offset=float(clocks["modest_offset_seconds"])),
            Condition(test, "large-startup-step", seconds,
                      clock_offset=float(clocks["large_offset_seconds"])),
        ]
    if test == "frequency-error-recovery":
        seconds = int(duration["frequency_error_recovery"])
        value = float(config["clock_tests"]["frequency_error_ppm"])
        return [Condition(test, "positive-frequency-error", seconds, frequency_ppm=value),
                Condition(test, "negative-frequency-error", seconds, frequency_ppm=-value)]
    if test == "packet-loss":
        seconds = int(duration["packet_loss"])
        result = [Condition(test, f"random-{value:g}pct", seconds,
                            drop_percent=float(value))
                  for value in config["loss_tests"]["random_percent"]]
        result.append(Condition(test, "burst-loss", seconds, burst_drop=True))
        return result
    if test == "failure-recovery":
        seconds = int(duration["failure_recovery"])
        return [Condition(test, name, seconds, failure=name) for name in (
            "server-restart", "client-restart", "transport-restart",
            "temporary-connectivity-loss", "connectivity-restoration")]
    raise ValueError(f"unknown test: {test}")


@dataclass
class Experiment:
    config_path: Path
    config: dict[str, Any]
    args: argparse.Namespace
    experiment_id: str
    result: Path
    manifest: dict[str, Any]
    command_log: CommandLogger
    hosts: dict[str, Host] = field(default_factory=dict)
    inventories: dict[str, dict[str, Any]] = field(default_factory=dict)
    snapshots: dict[str, dict[str, Any]] = field(default_factory=dict)
    load_calibration: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    client_baseline: dict[str, Any] | None = None
    current_alignment: dict[str, Any] | None = None
    cleanup_needed: bool = False
    interrupted: bool = False

    @classmethod
    def create(cls, args: argparse.Namespace) -> "Experiment":
        if args.resume:
            return cls.resume(args)
        config_path = Path(args.config).resolve()
        with config_path.open("rb") as stream:
            config = tomllib.load(stream)
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        suffix = f"{random.SystemRandom().randrange(1 << 24):06x}"
        experiment_id = f"{stamp}-{suffix}"
        result_root = Path(config["experiment"]["results_dir"])
        if not result_root.is_absolute():
            result_root = ROOT / result_root
        result = result_root / experiment_id
        for name in ("raw", "logs", "summaries", "plots"):
            (result / name).mkdir(parents=True, exist_ok=False)
        shutil.copy2(config_path, result / "config.toml")
        command_log = CommandLogger(result / "logs" / "orchestrator.jsonl", args.verbose)
        source_hash = source_digest()
        try:
            commit_result = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            commit = commit_result.stdout.strip() if commit_result.returncode == 0 else None
        except OSError:
            commit = None
        source_version = ((ROOT / "VERSION").read_text(encoding="utf-8").strip()
                          if (ROOT / "VERSION").exists() else None)
        warnings: list[str] = []
        if commit is None:
            warnings.append(
                "The source directory is not a Git worktree; git_commit is null. "
                "source_sha256 identifies the exact uploaded tree.")
        random_seed = (args.seed if args.seed is not None else
                       int(config["experiment"]["random_seed"]))
        manifest = {
            "schema_version": 1,
            "experiment_id": experiment_id,
            "name": config["experiment"]["name"],
            "started_at": utc_now(),
            "status": "initializing",
            "source_sha256": source_hash,
            "source_version": source_version,
            "git_commit": commit,
            "random_seed": random_seed,
            "requested_server_label": config["hosts"]["reference"]["label"],
            "ssh_server": config["hosts"]["reference"]["ssh"],
            "warnings": warnings,
            "conditions": [],
            "cleanup": {},
        }
        atomic_json(result / "manifest.json", manifest)
        remote_root = f"{config['experiment']['remote_prefix']}-{experiment_id}"
        experiment = cls(config_path, config, args, experiment_id, result,
                         manifest, command_log)
        experiment.hosts = {
            key: Host(key, config["hosts"][key], remote_root, command_log)
            for key in ("reference", "client")
        }
        return experiment

    @classmethod
    def resume(cls, args: argparse.Namespace) -> "Experiment":
        """Resume only a cleanup-certified, repetition-boundary result."""
        if args.inventory_only or args.transport or args.test or args.repeat \
                or args.seed is not None:
            raise ExperimentError(
                "--resume cannot be combined with inventory/transport/test/repeat/seed")
        result = Path(args.resume).resolve()
        manifest_path = result / "manifest.json"
        config_path = result / "config.toml"
        if not result.is_dir() or not manifest_path.is_file() or \
                not config_path.is_file():
            raise ExperimentError(
                f"resume directory lacks manifest.json or config.toml: {result}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        with config_path.open("rb") as stream:
            config = tomllib.load(stream)
        experiment_id = str(manifest.get("experiment_id", ""))
        if not experiment_id or result.name != experiment_id:
            raise ExperimentError("resume directory and manifest experiment_id differ")
        if manifest.get("status") not in ("failed", "interrupted"):
            raise ExperimentError(
                f"only failed/interrupted invocations can resume, got {manifest.get('status')!r}")
        conditions = manifest.get("conditions", [])
        if not isinstance(conditions, list) or any(
                row.get("status") not in ("completed", "bad_result")
                for row in conditions):
            raise ExperimentError(
                "resume requires a prefix containing only completed or bad-result conditions")
        cleanup = manifest.get("cleanup", {})
        for role in ("reference", "client"):
            row = cleanup.get(role, {})
            state = row.get("state") or {}
            if (row.get("returncode") != 0 or not row.get("remote_tree_removed")
                    or not state.get("restored") or state.get("restore_errors")):
                raise ExperimentError(
                    f"resume refused: prior cleanup was not certified for {role}")

        history = manifest.setdefault("resume_history", [])
        resume_index = len(history) + 1
        checkpoint = result / "raw" / "resume-checkpoints" / f"resume-{resume_index:02d}"
        checkpoint.mkdir(parents=True, exist_ok=False)
        for name in ("manifest.json", "run-order.json", "butterfy-system.json",
                     "rain-system.json", "topology-validation.json", "report.md"):
            source = result / name
            if source.is_file():
                shutil.copy2(source, checkpoint / name)

        new_source_hash = source_digest()
        old_source_hash = manifest.get("source_sha256")
        history.append({
            "resume_index": resume_index,
            "resumed_at": utc_now(),
            "previous_status": manifest.get("status"),
            "previous_failure": manifest.get("failure"),
            "completed_condition_prefix": len(conditions),
            "previous_source_sha256": old_source_hash,
            "resumed_source_sha256": new_source_hash,
            "previous_binary_sha256": manifest.get("binary_sha256"),
            "previous_cleanup": cleanup,
            "checkpoint": str(checkpoint.relative_to(result)),
        })
        source_history = manifest.setdefault("source_history", [])
        if not source_history:
            source_history.append({
                "phase": "initial",
                "source_sha256": old_source_hash,
                "conditions_through": len(conditions),
            })
        source_history.append({
            "phase": f"resume-{resume_index:02d}",
            "source_sha256": new_source_hash,
            "conditions_from": len(conditions) + 1,
        })
        if manifest.get("analysis") is not None:
            manifest.setdefault("analysis_history", []).append({
                "resume_index": resume_index,
                "analysis": manifest.get("analysis"),
                "analysis_error": manifest.get("analysis_error"),
            })
        manifest["source_sha256"] = new_source_hash
        manifest["status"] = "resuming"
        manifest["cleanup"] = {}
        manifest.pop("failure", None)
        manifest.pop("finished_at", None)
        manifest.pop("analysis", None)
        manifest.pop("analysis_error", None)
        manifest.setdefault("warnings", []).append(
            f"Invocation resumed at completed condition boundary {len(conditions)}; "
            f"see raw/resume-checkpoints/resume-{resume_index:02d}.")
        atomic_json(manifest_path, manifest)

        command_log = CommandLogger(result / "logs" / "orchestrator.jsonl", args.verbose)
        remote_root = f"{config['experiment']['remote_prefix']}-{experiment_id}"
        experiment = cls(config_path, config, args, experiment_id, result,
                         manifest, command_log)
        experiment.hosts = {
            key: Host(key, config["hosts"][key], remote_root, command_log)
            for key in ("reference", "client")
        }
        return experiment

    def update_manifest(self, **values: Any) -> None:
        self.manifest.update(values)
        atomic_json(self.result / "manifest.json", self.manifest)

    def select_management_path(self, loaded_transport: str | None) -> str:
        """Keep SSH control traffic off the fabric currently under load."""
        path = "ethernet" if loaded_transport == "ib40" else "infiniband"
        key = f"{path}_management_hostname"
        for host in self.hosts.values():
            address = host.config.get(key)
            if not address:
                raise ExperimentError(
                    f"hosts.{host.key}.{key} is required for out-of-path management")
            host.config["ssh_hostname"] = str(address)
        self.manifest["active_management_path"] = path
        return path

    def check_interrupted(self) -> None:
        if self.interrupted:
            raise KeyboardInterrupt

    def setup_hosts(self) -> None:
        build_requested = self.args.build
        if build_requested is None:
            build_requested = bool(self.config["experiment"].get("build", True))
        install_requested = bool(self.args.install or self.config["experiment"].get("install", False))
        for host in self.hosts.values():
            self.check_interrupted()
            host.run(["mkdir", "-p", f"{host.work}/source", f"{host.work}/build",
                      f"{host.work}/bin", f"{host.work}/state", f"{host.work}/run",
                      f"{host.work}/runs"])
            host.sync_source()
            host.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror",
                      f"{host.work}/source/experiment/clockctl.c", "-lm", "-o",
                      host.clockctl])
            if build_requested:
                configure = (
                    f"cd {shlex.quote(host.work)}/build && "
                    f"../source/configure --enable-rdma --disable-https-constraint "
                    f"--with-privsep-user={shlex.quote(str(self.config['experiment']['privsep_user']))} "
                    f"--prefix={shlex.quote(host.work + '/install')} "
                    f"--localstatedir={shlex.quote(host.work + '/state')} "
                    f"--runstatedir={shlex.quote(host.work + '/run')} && "
                    "make -j\"$(nproc)\""
                )
                host.run(["bash", "-lc", configure], timeout=600)
                if install_requested:
                    host.run(["bash", "-lc",
                              f"cd {shlex.quote(host.work)}/build && "
                              f"make install DESTDIR={shlex.quote(host.work + '/stage')}"] ,
                             timeout=300)
            else:
                configured_binary = host.config.get("binary")
                if not configured_binary:
                    raise ExperimentError("--no-build requires hosts.*.binary in the config")
                host.run(["cp", str(configured_binary), host.binary])
            host.run(["mkdir", "-p", f"{host.work}/state", f"{host.work}/run"], sudo=True)
            self.cleanup_needed = True

        hashes = {}
        for key, host in self.hosts.items():
            hashes[key] = host.run(
                ["sha256sum", host.binary], retry_safe=True).stdout.split()[0]
        self.manifest["binary_sha256"] = hashes
        if len(set(hashes.values())) != 1:
            self.manifest["warnings"].append(
                "Hosts produced different binary hashes; build logs and both hashes are retained.")
        self.update_manifest(status="inventory")

    def collect_inventory(self) -> None:
        interfaces = sorted({str(t[f"{side}_interface"])
                             for t in self.config["transports"].values()
                             for side in ("reference", "client")})
        rdma_devices_by_side = {
            side: sorted({str(t[f"{side}_rdma_device"])
                          for t in self.config["transports"].values()
                          if f"{side}_rdma_device" in t})
            for side in ("reference", "client")
        }
        for key, host in self.hosts.items():
            side = key
            arguments = ["--clockctl", host.clockctl]
            for interface in interfaces:
                arguments += ["--interface", interface]
            for device in rdma_devices_by_side[side]:
                arguments += ["--rdma-device", device]
            for service in ("systemd-timesyncd", "chrony", "ntp", "ntpd", "openntpd"):
                arguments += ["--service", service]
            inventory = json.loads(host.agent(
                "inventory", arguments, timeout=180, retry_safe=True).stdout)
            inventory["configured_benchmark_affinity"] = {
                name: self.config["transports"][name][f"{side}_cpu"]
                for name in TRANSPORTS
            }
            inventory["binary_sha256"] = self.manifest["binary_sha256"][key]
            inventory["source_sha256"] = self.manifest["source_sha256"]
            inventory["source_version"] = self.manifest["source_version"]
            inventory["git_commit"] = self.manifest["git_commit"]
            self.inventories[key] = inventory
            label = str(host.config["label"])
            atomic_json(self.result / f"{label}-system.json", inventory)

    @staticmethod
    def _driver(inventory_interface: dict[str, Any]) -> str | None:
        match = re.search(r"^driver:\s*(\S+)", inventory_interface.get("ethtool_driver", ""), re.M)
        return match.group(1) if match else None

    @staticmethod
    def _addresses(inventory_interface: dict[str, Any]) -> set[str]:
        try:
            rows = json.loads(inventory_interface["ip_address"])
        except (json.JSONDecodeError, KeyError):
            return set()
        return {info["local"] for row in rows for info in row.get("addr_info", [])
                if "local" in info}

    def validate_topology(self) -> None:
        errors: list[str] = []
        validation: dict[str, Any] = {}
        for name in TRANSPORTS:
            transport = self.config["transports"][name]
            validation[name] = {}
            for side in ("reference", "client"):
                inventory = self.inventories[side]
                interface_name = str(transport[f"{side}_interface"])
                interface = inventory["interfaces"].get(interface_name)
                prefix = f"{name}/{side}/{interface_name}"
                if not interface:
                    errors.append(f"{prefix}: configured interface does not exist")
                    continue
                checks = {
                    "speed_mbps": str(interface.get("speed")) == str(transport["expected_speed_mbps"]),
                    "pci_address": interface.get("pci_address") == transport[f"{side}_pci"],
                    "driver": self._driver(interface) == transport["expected_driver"],
                    "numa": str(interface.get("numa_node")) == str(transport["expected_numa"]),
                    "ip": transport[f"{side}_ip"] in self._addresses(interface),
                    "pci_id": str(transport["expected_pci_id"]).lower() in
                              interface.get("lspci", "").lower(),
                }
                if f"{side}_mac" in transport:
                    checks["mac"] = interface.get("address", "").lower() == \
                                    str(transport[f"{side}_mac"]).lower()
                peer_side = "client" if side == "reference" else "reference"
                route = self.hosts[side].run([
                    "ip", "-j", "route", "get", str(transport[f"{peer_side}_ip"]),
                    "from", str(transport[f"{side}_ip"])
                ], check=False, retry_safe=True)
                try:
                    route_rows = json.loads(route.stdout)
                except json.JSONDecodeError:
                    route_rows = []
                route_source = None
                if route_rows:
                    # iproute2 reports the selected source as either ``prefsrc``
                    # or ``from`` depending on its version and whether an
                    # explicit source was supplied to ``route get``.
                    route_source = route_rows[0].get("prefsrc", route_rows[0].get("from"))
                checks["route"] = bool(route_rows and route_rows[0].get("dev") == interface_name
                                       and route_source == transport[f"{side}_ip"])
                rdma_key = f"{side}_rdma_device"
                if rdma_key in transport:
                    rdma_name = str(transport[rdma_key])
                    rdma = inventory["rdma"].get(rdma_name)
                    checks["rdma_device"] = rdma is not None
                    if rdma:
                        checks["rdma_pci"] = rdma.get("pci_address") == transport[f"{side}_pci"]
                        checks["rdma_active"] = "PORT_ACTIVE" in rdma.get("ibv_devinfo", "")
                        checks["link_layer"] = transport["expected_link_layer"].lower() in \
                                               rdma.get("ibv_devinfo", "").lower()
                validation[name][side] = checks
                for check, passed in checks.items():
                    if not passed:
                        errors.append(f"{prefix}: topology check {check} failed")
            if name == "ib40":
                validation[name]["hardware_note"] = (
                    "The installed PCI 15b3:1011 adapter identifies as MT27600 Connect-IB; "
                    "the config explicitly maps the requested ConnectX-3-labelled ib40 path "
                    "to this sole active 40Gb InfiniBand pair."
                )
        atomic_json(self.result / "topology-validation.json", validation)
        if errors:
            raise TopologyFailure("topology validation failed:\n  " + "\n  ".join(errors))

    def snapshot_and_prepare(self) -> None:
        for key, host in self.hosts.items():
            arguments = ["--state", host.state_path, "--clockctl", host.clockctl]
            services = list(host.config.get("stop_clock_services", []))
            for service in services:
                arguments += ["--service", service]
            snapshot = json.loads(host.agent(
                "snapshot", arguments, retry_safe=True).stdout)
            self.snapshots[key] = snapshot
            prepare = ["--state", host.state_path]
            for service in services:
                prepare += ["--stop-service", service]
            host.agent("prepare", prepare)
        self.update_manifest(status="running")
        self.wait_reference_clock_stable()

    def wait_reference_clock_stable(self) -> None:
        """Let any pre-existing reference slew finish without touching its clock."""
        limit_us = int(self.config["experiment"].get(
            "reference_stability_offset_us", 5000))
        timeout = float(self.config["experiment"].get(
            "reference_stability_timeout_seconds", 900))
        poll_seconds = float(self.config["experiment"].get(
            "reference_stability_poll_seconds", 5))
        deadline = time.monotonic() + timeout
        timeline: list[dict[str, Any]] = []
        next_report = 0.0
        while True:
            self.check_interrupted()
            observed = self.hosts["reference"].clock_snapshot()
            timeline.append({"observed_at": utc_now(), **observed})
            pending_us = int(observed.get("offset_us", 0))
            if abs(pending_us) <= limit_us:
                break
            now = time.monotonic()
            if now >= deadline:
                self.manifest["reference_stability_timeline"] = timeline
                atomic_json(self.result / "manifest.json", self.manifest)
                raise InfrastructureFailure(
                    "butterfly retained a pending clock adjustment of "
                    f"{pending_us} us after {timeout:g} seconds")
            if now >= next_report:
                print(f"reference_pending_offset_us={pending_us}", flush=True)
                next_report = now + 30.0
            time.sleep(min(poll_seconds, max(0.0, deadline - now)))
        self.manifest["reference_stability_timeline"] = timeline
        self.manifest["reference_stable_offset_us"] = pending_us
        atomic_json(self.result / "manifest.json", self.manifest)

    def restore_client_clock_baseline(self) -> None:
        host = self.hosts["client"]
        clock = self.client_baseline or self.snapshots["client"]["clock"]
        # Cancel any experiment-created slew before setting the frequency or
        # placing the clock.  Otherwise it can continue to move the target
        # between the following helper calls.
        host.agent("clock", ["--clockctl", host.clockctl, "clear-offset"])
        host.agent("clock", ["--clockctl", host.clockctl,
                             "set-frequency-scaled", str(clock["frequency_scaled_ppm"])])
        host.agent("clock", ["--clockctl", host.clockctl, "restore-time",
                             str(clock["realtime_ns"]), str(clock["monotonic_ns"])])
        host.run(["truncate", "-s", "0", f"{host.work}/state/ntpd.drift"],
                 sudo=True, check=False)

    def measure_relative_clock(self, attempts: int = 9) -> dict[str, Any]:
        """Estimate reference-minus-client time without modifying either host.

        Each remote snapshot is associated with the midpoint of its local SSH
        round trip.  Taking the lowest-uncertainty attempt makes this suitable
        for establishing a common starting point; measured NTP samples, not
        this SSH estimate, remain the experiment data.
        """
        measurements: list[dict[str, Any]] = []
        for attempt in range(attempts):
            r0 = time.monotonic_ns()
            reference = self.hosts["reference"].clock_snapshot()
            r1 = time.monotonic_ns()
            c0 = time.monotonic_ns()
            client = self.hosts["client"].clock_snapshot()
            c1 = time.monotonic_ns()
            reference_midpoint = (r0 + r1) // 2
            client_midpoint = (c0 + c1) // 2
            # The experiment uses raw CLOCK_REALTIME at all four timestamp
            # placements.  The runner has already waited for butterfly's
            # pre-existing adjtime correction to finish.
            reference_at_client = (int(reference["realtime_ns"]) +
                                   client_midpoint - reference_midpoint)
            measurements.append({
                "attempt": attempt + 1,
                "reference_minus_client_ns": (
                    reference_at_client - int(client["realtime_ns"])),
                "uncertainty_ns": ((r1 - r0) + (c1 - c0)) // 2,
                "reference_snapshot": reference,
                "client_snapshot": client,
            })
        ranked = sorted(measurements, key=lambda row: row["uncertainty_ns"])
        candidate_count = max(3, (attempts + 1) // 2)
        candidates = ranked[:candidate_count]
        # A single minimum-RTT SSH exchange can still be directionally
        # asymmetric.  The median of the low-uncertainty half rejects that
        # tail while keeping slow/status-delayed attempts out of the estimate.
        estimate_ns = int(statistics.median(
            row["reference_minus_client_ns"] for row in candidates))
        best = dict(candidates[0])
        best["reference_minus_client_ns"] = estimate_ns
        best["selection"] = "median of lowest-uncertainty attempts"
        best["candidate_count"] = candidate_count
        return {"best": best, "attempts": measurements,
                "candidate_attempts": [row["attempt"] for row in candidates]}

    def establish_client_baseline(self, repetition: int) -> dict[str, Any]:
        """Align rain near butterfly once per repetition and save that baseline."""
        self.client_baseline = None
        self.restore_client_clock_baseline()
        tolerance_ns = int(float(self.config["experiment"].get(
            "alignment_tolerance_ms", 20.0)) * 1_000_000)
        measurement_attempts = int(self.config["experiment"].get(
            "alignment_measurement_attempts", 9))
        correction_rounds = int(self.config["experiment"].get(
            "alignment_correction_rounds", 6))
        if measurement_attempts < 3 or correction_rounds < 1:
            raise ExperimentError(
                "alignment_measurement_attempts must be >=3 and "
                "alignment_correction_rounds must be >=1")
        alignment: dict[str, Any] = {
            "repetition": repetition,
            "method": ("SSH midpoint estimate of butterfly CLOCK_REALTIME, "
                       "median of low-uncertainty attempts, used only for "
                       "initial clock placement"),
            "tolerance_ns": tolerance_ns,
            "measurement_attempts": measurement_attempts,
            "maximum_correction_rounds": correction_rounds,
            "corrections": [],
            "confirmations": [],
        }
        verification: dict[str, Any] | None = None
        residual_ns: int | None = None
        for correction_round in range(1, correction_rounds + 1):
            estimate = self.measure_relative_clock(measurement_attempts)
            correction_ns = int(estimate["best"]["reference_minus_client_ns"])
            estimate["correction_round"] = correction_round
            estimate["applied_correction_ns"] = None
            alignment["corrections"].append(estimate)
            if abs(correction_ns) <= tolerance_ns:
                confirmation = self.measure_relative_clock(measurement_attempts)
                confirmation["correction_round"] = correction_round
                alignment["confirmations"].append(confirmation)
                residual_ns = int(
                    confirmation["best"]["reference_minus_client_ns"])
                if abs(residual_ns) <= tolerance_ns:
                    verification = confirmation
                    break
                correction_ns = residual_ns
            self.hosts["client"].agent("clock", [
                "--clockctl", self.hosts["client"].clockctl,
                "offset-seconds", f"{correction_ns / 1e9:.9f}"])
            estimate["applied_correction_ns"] = correction_ns
            time.sleep(0.25)
        if verification is None or residual_ns is None:
            final = self.measure_relative_clock(measurement_attempts)
            residual_ns = int(final["best"]["reference_minus_client_ns"])
            verification = final
        alignment["verification"] = verification
        alignment["verified_reference_minus_client_ns"] = residual_ns
        if abs(residual_ns) > tolerance_ns:
            alignment["failed_at"] = utc_now()
            self.manifest.setdefault("clock_baseline_failures", []).append(alignment)
            atomic_json(self.result / "manifest.json", self.manifest)
            raise InfrastructureFailure(
                "could not align rain to butterfly within "
                f"{tolerance_ns / 1e6:g} ms (residual {residual_ns / 1e6:.3f} ms)")
        baseline = self.hosts["client"].clock_snapshot()
        self.client_baseline = baseline
        alignment["client_baseline"] = baseline
        alignment["established_at"] = utc_now()
        self.current_alignment = alignment
        self.manifest.setdefault("clock_baselines", []).append(alignment)
        atomic_json(self.result / "manifest.json", self.manifest)
        return alignment

    def config_text(self, transport_name: str, role: str) -> str:
        transport = self.config["transports"][transport_name]
        backend = transport["backend"]
        port = int(self.config["experiment"]["ntp_port"])
        if role == "reference":
            line = f"listen on {transport['reference_ip']} port {port} transport {backend}"
            if backend != "udp":
                line += f" device {transport['reference_rdma_device']} ibport {transport['rdma_port']}"
            return line + "\n"
        lines = [f"query from {transport['client_ip']}"]
        line = (f"server {transport['reference_ip']} port {port} "
                f"transport {backend}")
        if backend != "udp":
            line += f" device {transport['client_rdma_device']} ibport {transport['rdma_port']}"
        if backend == "raw_udp":
            line += f" lladdr {transport['reference_mac']}"
        line += " trusted"
        lines.append(line)
        return "\n".join(lines) + "\n"

    def upload_configs(self, run_tag: str, transport: str) -> dict[str, str]:
        paths: dict[str, str] = {}
        local_directory = self.result / "raw" / "configs" / run_tag
        local_directory.mkdir(parents=True, exist_ok=True)
        for role, host in self.hosts.items():
            local = local_directory / f"{role}.conf"
            local.write_text(self.config_text(transport, role), encoding="utf-8")
            remote_directory = f"{host.work}/runs/{run_tag}"
            host.run(["mkdir", "-p", remote_directory])
            remote = f"{remote_directory}/{role}.conf"
            host.rsync_to(local, remote)
            paths[role] = remote
            host.agent("control", ["--path", f"{remote_directory}/control",])
        return paths

    def daemon_environment(self, run_tag: str, transport: str,
                           condition: Condition, role: str) -> list[str]:
        host = self.hosts[role]
        remote_directory = f"{host.work}/runs/{run_tag}"
        values = {
            "OPENNTPD_EXPERIMENT_ID": self.experiment_id,
            "OPENNTPD_EXPERIMENT_REPETITION": run_tag.split("-", 1)[0][3:],
            "OPENNTPD_EXPERIMENT_TRANSPORT": transport,
            "OPENNTPD_EXPERIMENT_TEST": condition.test,
            "OPENNTPD_EXPERIMENT_CONDITION": condition.name,
            "OPENNTPD_EXPERIMENT_ROLE": role,
            "OPENNTPD_EXPERIMENT_TRACE": f"{remote_directory}/{role}-trace.jsonl",
            "OPENNTPD_EXPERIMENT_CONTROL": f"{remote_directory}/control",
            "OPENNTPD_EXPERIMENT_INTERVAL_SECONDS": str(
                self.config["experiment"]["sample_interval_seconds"]),
            "OPENNTPD_EXPERIMENT_TIMEOUT_SECONDS": str(
                self.config["experiment"]["reply_timeout_seconds"]),
            "OPENNTPD_EXPERIMENT_SEED": str(self.manifest["random_seed"]),
            "OPENNTPD_EXPERIMENT_DROP_PPM": (
                str(round(condition.drop_percent * 10000)) if role == "reference" else "0"),
            "OPENNTPD_EXPERIMENT_BURST_DROP_EVERY": (
                str(self.config["loss_tests"]["burst_every"])
                if role == "reference" and condition.burst_drop else "0"),
            "OPENNTPD_EXPERIMENT_BURST_DROP_LENGTH": (
                str(self.config["loss_tests"]["burst_length"])
                if role == "reference" and condition.burst_drop else "0"),
            "OPENNTPD_EXPERIMENT_REFERENCE": "1" if role == "reference" else "0",
            "OPENNTPD_EXPERIMENT_NO_DISCIPLINE": (
                "0" if condition.discipline or role == "reference" else "1"),
        }
        return [f"{key}={value}" for key, value in values.items()]

    def start_daemon(self, run_tag: str, transport: str, condition: Condition,
                     role: str, config_path: str) -> tuple[str, int]:
        host = self.hosts[role]
        remote_directory = f"{host.work}/runs/{run_tag}"
        name = f"{run_tag}-{role}-ntpd"
        arguments = ["--state", host.state_path, "--name", name,
                     "--log", f"{remote_directory}/{role}-ntpd.log",
                     "--cwd", remote_directory,
                     "--cpu", str(self.config["transports"][transport][f"{role}_cpu"])]
        for assignment in self.daemon_environment(run_tag, transport, condition, role):
            arguments += ["--env", assignment]
        arguments += ["--", host.binary, "-d", "-v", "-f", config_path,
                      "-p", f"{remote_directory}/{role}.pid"]
        entry = json.loads(host.agent("start", arguments).stdout)
        return name, int(entry["pid"])

    def wait_ready(self, host: Host, log_path: str, process_name: str,
                   timeout: float = 15.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.check_interrupted()
            result = host.run(
                ["grep", "-q", "ntp engine ready", log_path],
                check=False, retry_safe=True)
            if result.returncode == 0:
                return
            status = json.loads(host.agent(
                "status", ["--state", host.state_path, "--name", process_name],
                retry_safe=True).stdout)
            entry = status.get("processes", {}).get(process_name, {})
            if entry and not entry.get("running", False):
                tail = host.run(
                    ["tail", "-80", log_path], check=False,
                    retry_safe=True).stdout
                raise InfrastructureFailure(f"{process_name} exited before ready:\n{tail}")
            time.sleep(0.25)
        tail = host.run(
            ["tail", "-80", log_path], check=False, retry_safe=True).stdout
        raise InfrastructureFailure(f"{process_name} did not become ready:\n{tail}")

    def start_tracked(self, host: Host, run_tag: str, name: str,
                      command: list[str], *, cpu: str | None = None,
                      log_suffix: str | None = None) -> tuple[str, int]:
        remote_directory = f"{host.work}/runs/{run_tag}"
        tracked = f"{run_tag}-{host.key}-{name}"
        arguments = ["--state", host.state_path, "--name", tracked,
                     "--log", f"{remote_directory}/{log_suffix or name}.log",
                     "--cwd", remote_directory]
        if cpu:
            arguments += ["--cpu", cpu]
        arguments += ["--", *command]
        entry = json.loads(host.agent("start", arguments).stdout)
        return tracked, int(entry["pid"])

    def stop_tracked(self, host: Host, name: str) -> None:
        host.agent("stop", ["--state", host.state_path, "--name", name,
                            "--grace", "3"], check=False)

    def process_running(self, host: Host, name: str) -> bool:
        status = json.loads(host.agent(
            "status", ["--state", host.state_path, "--name", name],
            retry_safe=True).stdout)
        return bool(status.get("processes", {}).get(name, {}).get("running", False))

    @staticmethod
    def successful_load_group_log(contents: str) -> bool:
        """Return true only for a completed load group whose jobs all passed."""
        for line in reversed(contents.splitlines()):
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            jobs = value.get("jobs") if isinstance(value, dict) else None
            return bool(jobs) and all(
                isinstance(job, dict) and job.get("returncode") == 0
                for job in jobs)
        return False

    def require_process_running(self, host: Host, name: str,
                                description: str, delay: float = 0.25,
                                allow_successful_exit: bool = False) -> None:
        time.sleep(delay)
        status = json.loads(host.agent(
            "status", ["--state", host.state_path, "--name", name],
            retry_safe=True).stdout)
        entry = status.get("processes", {}).get(name, {})
        if entry.get("running", False):
            return
        log_path = entry.get("log")
        tail = host.run(["tail", "-80", str(log_path)], check=False,
                        retry_safe=True).stdout \
            if log_path else ""
        # Very short burst jobs can legitimately complete while the status
        # round trip is in flight.  Accept that only when the group supervisor
        # recorded a nonempty set of zero exit codes; per-stream traffic logs
        # are validated again when the condition is collected.
        if allow_successful_exit and self.successful_load_group_log(tail):
            return
        raise InfrastructureFailure(
            f"{description} exited immediately on {host.ssh}:\n{tail}")

    def start_samplers(self, run_tag: str, transport: str, duration: int,
                       daemon_pids: dict[str, int], daemon_names: dict[str, str],
                       tracked: list[tuple[Host, str]]) -> None:
        for role, host in self.hosts.items():
            output = f"{host.work}/runs/{run_tag}/{role}-system.jsonl"
            name, _ = self.start_tracked(host, run_tag, "system-sampler", [
                "python3", host.sampler_path, "--output", output,
                "--clockctl", host.clockctl, "--interface",
                str(self.config["transports"][transport][f"{role}_interface"]),
                "--duration", str(duration + 5), "--interval", "1",
                "--pid", str(daemon_pids[role]),
                "--agent-state", host.state_path,
                "--process-name", daemon_names[role],
            ])
            tracked.append((host, name))

    def start_cpu_load(self, run_tag: str, transport: str, condition: Condition,
                       tracked: list[tuple[Host, str]]) -> None:
        assert condition.load is not None
        placement = condition.load["placement"]
        numa = int(self.config["transports"][transport]["expected_numa"])
        started: list[tuple[Host, str]] = []
        for role, host in self.hosts.items():
            if placement == "unrelated":
                cpus = str(host.config["unrelated_load_cpus"])
                command = ["stress-ng", "--cpu", "4", "--cpu-method", "all",
                           "--timeout", f"{condition.duration}s", "--metrics-brief"]
                name, _ = self.start_tracked(host, run_tag, "cpu-load", command, cpu=cpus)
            else:
                cpus = str(host.config[f"numa{numa}_load_cpus"])
                command = ["numactl", f"--physcpubind={cpus}", f"--membind={numa}",
                           "stress-ng", "--cpu", "4", "--vm", "2", "--vm-bytes", "25%",
                           "--timeout", f"{condition.duration}s", "--metrics-brief"]
                name, _ = self.start_tracked(host, run_tag, "numa-load", command)
            tracked.append((host, name))
            started.append((host, name))
        for host, name in started:
            self.require_process_running(host, name, "CPU contention generator")

    def network_port(self, run_tag: str) -> int:
        return 22000 + int(hashlib.sha256(run_tag.encode()).hexdigest()[:4], 16) % 10000

    def start_network_load(self, run_tag: str, transport_name: str,
                           load: dict[str, Any], duration: int,
                           tracked: list[tuple[Host, str]], index: int = 0) -> None:
        level = int(load["level"])
        if level <= 0:
            return
        transport = self.config["transports"][transport_name]
        direction = load["direction"]
        if direction == "reference-to-client":
            flows = [("reference", "client")]
        elif direction == "client-to-reference":
            flows = [("client", "reference")]
        else:
            # perftest cannot combine its software rate limiter with -b.
            # Two independently rate-limited unidirectional flows also give
            # Ethernet and InfiniBand identical directional semantics.
            flows = [("client", "reference"), ("reference", "client")]
        speed_gbps = float(transport["expected_speed_mbps"]) / 1000.0
        mode = load["mode"]
        backend = str(transport.get("contention_backend", "iperf3"))
        stream_key = ("perftest_streams" if backend == "perftest_ud" else
                      "ethernet_streams")
        streams = int(self.config["network_load"][stream_key])
        if streams < 1:
            raise ExperimentError(f"{stream_key} must be positive")
        calibrating = bool(load.get("calibration"))
        capacity: dict[str, Any] | None = None
        if not calibrating:
            capacity = self.load_calibration.get(transport_name, {}).get(mode)
            if capacity is None:
                raise InfrastructureFailure(
                    f"no {mode} load calibration exists for {transport_name}")
        compensation_key = ("perftest_rate_compensation" if backend == "perftest_ud"
                            else "iperf_rate_compensation")
        compensation = float(self.config["network_load"].get(compensation_key, 1.0))
        calibration_directions = 2

        def stream_cpu(host: Host, stream_index: int) -> str:
            cpus = [part.strip() for part in
                    str(host.config["unrelated_load_cpus"]).split(",")
                    if part.strip()]
            if not cpus:
                raise ExperimentError(
                    f"{host.key} has no unrelated_load_cpus configured")
            return cpus[stream_index % len(cpus)]

        # Start every receiver first.  This both reduces load staggering and
        # avoids one direction consuming the setup time of the other.
        jobs: list[dict[str, Any]] = []
        for flow_index, (sender_role, receiver_role) in enumerate(flows):
            sender = self.hosts[sender_role]
            receiver = self.hosts[receiver_role]
            sender_ip = str(transport[f"{sender_role}_ip"])
            receiver_ip = str(transport[f"{receiver_role}_ip"])
            for stream_index in range(streams):
                port = (self.network_port(run_tag) + index * 32 +
                        flow_index * streams + stream_index)
                suffix = f"{index}-{flow_index}-{stream_index}"
                if backend == "perftest_ud":
                    large_key = ("ib_large_message" if transport_name == "ib40"
                                 else "roce_large_message")
                    message_size = int(self.config["network_load"][
                        large_key if mode == "bandwidth" else "ib_small_message"])
                    server_command = [
                        "ib_send_bw", "-d",
                        str(transport[f"{receiver_role}_rdma_device"]),
                        "-i", str(transport["rdma_port"]), "-c", "UD", "-s",
                        str(message_size), "-D", str(duration), "-f", "0", "-F",
                        "-p", str(port), "--report_gbits"]
                    client_command = [
                        "ib_send_bw", "-d",
                        str(transport[f"{sender_role}_rdma_device"]),
                        "-i", str(transport["rdma_port"]), "-c", "UD", "-s",
                        str(message_size), "-D", str(duration), "-f", "0", "-F",
                        "-p", str(port), "--report_gbits"]
                    if mode == "bandwidth":
                        if calibrating:
                            rate = speed_gbps * level / 100.0 / streams
                        else:
                            assert capacity is not None
                            rate = (float(capacity["bits_per_second"]) / 1e9 *
                                    compensation * level / 100.0 /
                                    (calibration_directions * streams))
                        client_command += [f"--rate_limit={rate:.3f}",
                                           "--rate_units=g",
                                           "--rate_limit_type=SW"]
                    else:
                        if calibrating:
                            pps = (speed_gbps * 1e9 * level / 100.0 / streams /
                                   ((message_size + 64) * 8))
                        else:
                            assert capacity is not None
                            pps = (float(capacity["packets_per_second"]) *
                                   compensation * level / 100.0 /
                                   (calibration_directions * streams))
                        client_command += [f"--rate_limit={pps:.0f}",
                                           "--rate_units=p",
                                           "--rate_limit_type=SW"]
                    client_command.append(receiver_ip)
                    prefix = "ib-load"
                    description = "RDMA UD contention"
                elif backend == "iperf3":
                    payload = int(self.config["network_load"][
                        "large_udp_payload" if mode == "bandwidth" else
                        "small_udp_payload"])
                    if calibrating:
                        rate = speed_gbps * level / 100.0 / streams
                    else:
                        assert capacity is not None
                        if mode == "bandwidth":
                            per_stream_bps = (
                                float(capacity["bits_per_second"]) * compensation *
                                level / 100.0 /
                                (calibration_directions * streams))
                        else:
                            per_stream_pps = (
                                float(capacity["packets_per_second"]) * compensation *
                                level / 100.0 /
                                (calibration_directions * streams))
                            per_stream_bps = per_stream_pps * payload * 8
                        rate = per_stream_bps / 1e9
                    server_command = ["iperf3", "-s", "-1", "-B", receiver_ip,
                                      "-p", str(port), "-J"]
                    client_command = [
                        "iperf3", "-c", receiver_ip, "-B", sender_ip,
                        "-p", str(port), "-u", "-b", f"{rate:.3f}G",
                        "-l", str(payload), "-t", str(duration), "-J",
                        "--get-server-output"]
                    prefix = "iperf"
                    description = "kernel UDP contention"
                else:
                    raise ExperimentError(
                        f"unknown contention backend {backend!r} for {transport_name}")
                jobs.append({
                    "sender": sender, "receiver": receiver,
                    "sender_cpu": stream_cpu(sender, stream_index),
                    "receiver_cpu": stream_cpu(receiver, stream_index),
                    "server_command": server_command,
                    "client_command": client_command,
                    "prefix": prefix, "suffix": suffix,
                    "description": description,
                })

        def start_groups(stage: str) -> list[tuple[Host, str, str]]:
            grouped: dict[str, list[dict[str, Any]]] = {}
            descriptions: dict[str, set[str]] = {}
            for job in jobs:
                host = job["receiver" if stage == "server" else "sender"]
                grouped.setdefault(host.key, []).append({
                    "command": job[f"{stage}_command"],
                    "cpu": job[f"{'receiver' if stage == 'server' else 'sender'}_cpu"],
                    "log": (f"{host.work}/runs/{run_tag}/"
                            f"{job['prefix']}-{stage}-{job['suffix']}.log"),
                })
                descriptions.setdefault(host.key, set()).add(job["description"])
            started: list[tuple[Host, str, str]] = []
            local_directory = self.result / "raw" / "load-specs" / run_tag
            local_directory.mkdir(parents=True, exist_ok=True)
            for host_key, host_jobs in grouped.items():
                host = self.hosts[host_key]
                local_spec = local_directory / f"{index}-{stage}-{host_key}.json"
                atomic_json(local_spec, {"jobs": host_jobs})
                remote_spec = (f"{host.work}/runs/{run_tag}/"
                               f"load-spec-{index}-{stage}.json")
                host.rsync_to(local_spec, remote_spec)
                name, _ = self.start_tracked(
                    host, run_tag, f"load-group-{index}-{stage}",
                    ["python3", host.load_group_path, "--spec", remote_spec],
                    log_suffix=f"load-group-{index}-{stage}")
                tracked.append((host, name))
                started.append((host, name,
                                "/".join(sorted(descriptions[host_key]))))
            return started

        servers = start_groups("server")
        time.sleep(0.5)
        for receiver, server_name, description in servers:
            self.require_process_running(receiver, server_name,
                                         f"{description} server", delay=0)
        clients = start_groups("client")
        time.sleep(0.25)
        for sender, client_name, description in clients:
            self.require_process_running(sender, client_name,
                                         f"{description} client", delay=0,
                                         allow_successful_exit=True)

    def daemon_health(self, daemon_names: dict[str, str]) -> None:
        for role, name in daemon_names.items():
            if not self.process_running(self.hosts[role], name):
                raise InfrastructureFailure(f"{role} OpenNTPD process exited unexpectedly")

    def wait_load_completion(self, entries: list[tuple[Host, str]],
                             daemon_names: dict[str, str],
                             timeout: float = 20.0) -> None:
        """Let generators flush metrics after the observation window."""
        deadline = time.monotonic() + timeout
        while True:
            running = [(host, name) for host, name in entries
                       if self.process_running(host, name)]
            if not running:
                return
            self.daemon_health(daemon_names)
            if time.monotonic() >= deadline:
                names = ", ".join(name for _, name in running)
                raise InfrastructureFailure(
                    f"background generators did not finish within {timeout:g}s: "
                    f"{names}")
            time.sleep(0.25)

    def record_action(self, record: dict[str, Any], action: str,
                      **values: Any) -> None:
        observed = self.hosts["client"].clock_snapshot()
        record["actions"].append({
            "action": action,
            "time_ns": int(observed["realtime_ns"]),
            "client_realtime_ns": int(observed["realtime_ns"]),
            "client_monotonic_ns": int(observed["monotonic_ns"]),
            "orchestrator_time_ns": time.time_ns(),
            **values,
        })

    def restart_daemon(self, run_tag: str, transport: str, condition: Condition,
                       role: str, config_path: str, daemon_names: dict[str, str],
                       daemon_pids: dict[str, int]) -> None:
        host = self.hosts[role]
        self.stop_tracked(host, daemon_names[role])
        name, pid = self.start_daemon(run_tag, transport, condition, role, config_path)
        daemon_names[role] = name
        daemon_pids[role] = pid
        self.wait_ready(host, f"{host.work}/runs/{run_tag}/{role}-ntpd.log", name)

    def execute_failure(self, run_tag: str, transport: str, condition: Condition,
                        config_paths: dict[str, str], daemon_names: dict[str, str],
                        daemon_pids: dict[str, int], phase: str) -> None:
        failure = condition.failure
        if failure == "server-restart" and phase == "middle":
            self.restart_daemon(run_tag, transport, condition, "reference",
                                config_paths["reference"], daemon_names, daemon_pids)
        elif failure == "client-restart" and phase == "middle":
            self.restart_daemon(run_tag, transport, condition, "client",
                                config_paths["client"], daemon_names, daemon_pids)
        elif failure == "transport-restart" and phase == "middle":
            for role, host in self.hosts.items():
                host.agent("signal", ["--state", host.state_path,
                           "--name", daemon_names[role],
                           "--signal", "SIGUSR1"])
        elif failure == "temporary-connectivity-loss":
            if phase == "middle":
                self.hosts["reference"].agent("control", ["--path",
                    f"{self.hosts['reference'].work}/runs/{run_tag}/control", "--drop-all"])
            elif phase == "late":
                self.hosts["reference"].agent("control", ["--path",
                    f"{self.hosts['reference'].work}/runs/{run_tag}/control"])
        elif failure == "connectivity-restoration":
            if phase == "early":
                self.hosts["reference"].agent("control", ["--path",
                    f"{self.hosts['reference'].work}/runs/{run_tag}/control", "--drop-all"])
            elif phase == "middle":
                self.hosts["reference"].agent("control", ["--path",
                    f"{self.hosts['reference'].work}/runs/{run_tag}/control"])

    def wait_interval(self, seconds: float, daemon_names: dict[str, str],
                      *, health: bool = True) -> None:
        deadline = time.monotonic() + seconds
        next_health = time.monotonic()
        while time.monotonic() < deadline:
            self.check_interrupted()
            if health and time.monotonic() >= next_health:
                self.daemon_health(daemon_names)
                next_health = time.monotonic() + 2.0
            time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))

    def collect_run(self, run_tag: str) -> Path:
        destination = self.result / "logs" / run_tag
        for role, host in self.hosts.items():
            host_destination = destination / str(host.config["label"])
            host.rsync_from(f"{host.work}/runs/{run_tag}/", host_destination)
        return destination

    def background_load_metrics(self, collected: Path, transport_name: str,
                                load: dict[str, Any], *,
                                intervals: int = 1) -> dict[str, Any]:
        """Validate every generator and return its observed aggregate rate."""
        from experiment.analyze import parse_achieved_load

        transport = self.config["transports"][transport_name]
        backend = str(transport.get("contention_backend", "iperf3"))
        streams = int(self.config["network_load"][
            "perftest_streams" if backend == "perftest_ud" else
            "ethernet_streams"])
        directions = 2 if load.get("direction") == "bidirectional" else 1
        prefix = "ib-load-client-" if backend == "perftest_ud" else \
                 "iperf-client-"
        load_logs = list(collected.rglob(prefix + "*.log"))
        expected_logs = streams * directions * intervals
        valid_logs = 0
        for path in load_logs:
            contents = path.read_text(encoding="utf-8", errors="replace")
            if backend == "perftest_ud":
                valid = "BW average" in contents and bool(re.search(
                    r"^\s*\d+\s+\d+\s+[-+0-9.eE]+\s+"
                    r"[-+0-9.eE]+\s+[-+0-9.eE]+\s*$", contents, re.M))
            else:
                try:
                    value, _ = json.JSONDecoder().raw_decode(
                        contents[contents.index("{"):])
                except (ValueError, json.JSONDecodeError):
                    valid = False
                else:
                    valid = isinstance(value.get("end"), dict) and \
                            not value.get("error")
            valid_logs += bool(valid)
        if len(load_logs) != expected_logs or valid_logs != expected_logs:
            raise InfrastructureFailure(
                "background traffic generator completion mismatch: "
                f"expected {expected_logs}, found {len(load_logs)}, "
                f"valid {valid_logs}")
        achieved_bps, achieved_pps = parse_achieved_load(collected)
        if achieved_bps is None or achieved_pps is None:
            raise InfrastructureFailure(
                "background traffic generator did not report achieved "
                "bandwidth and packet rate")
        return {
            "background_generator_logs": len(load_logs),
            "valid_background_generator_logs": valid_logs,
            "achieved_background_bits_per_second": achieved_bps,
            "achieved_background_packets_per_second": achieved_pps,
        }

    def preflight_transport_restarts(self) -> None:
        """Open, exchange, restart, and exchange on every selected backend.

        This runs with the hosts' original clock services active and with
        client discipline disabled.  It catches backend lifecycle defects
        before the long reference-stability gate and measured matrix.
        """
        transports = [self.args.transport] if self.args.transport else list(TRANSPORTS)
        records: list[dict[str, Any]] = []
        fatal_names = FATAL_TRANSPORT_EVENTS
        for transport in transports:
            self.check_interrupted()
            management_path = self.select_management_path(transport)
            run_tag = f"rep000-{transport}-transport-preflight"
            condition = Condition(
                "transport-preflight", "restart", 5, discipline=False,
                failure="transport-restart")
            record: dict[str, Any] = {
                "transport": transport,
                "run_tag": run_tag,
                "management_path": management_path,
                "started_at": utc_now(),
                "status": "running",
            }
            records.append(record)
            self.manifest["transport_preflight"] = records
            atomic_json(self.result / "manifest.json", self.manifest)
            tracked: list[tuple[Host, str]] = []
            daemon_names: dict[str, str] = {}
            daemon_pids: dict[str, int] = {}
            collected: Path | None = None
            try:
                configs = self.upload_configs(run_tag, transport)
                for role in ("reference", "client"):
                    name, pid = self.start_daemon(
                        run_tag, transport, condition, role, configs[role])
                    daemon_names[role] = name
                    daemon_pids[role] = pid
                    tracked.append((self.hosts[role], name))
                    self.wait_ready(
                        self.hosts[role],
                        f"{self.hosts[role].work}/runs/{run_tag}/{role}-ntpd.log",
                        name)
                self.wait_interval(2.0, daemon_names)
                self.execute_failure(
                    run_tag, transport, condition, configs,
                    daemon_names, daemon_pids, "middle")
                record["restart_at"] = utc_now()
                self.wait_interval(3.0, daemon_names)
                for role, host in self.hosts.items():
                    log_path = f"{host.work}/runs/{run_tag}/{role}-ntpd.log"
                    restarted = host.run(
                        ["grep", "-q", "experiment transports restarted", log_path],
                        check=False, retry_safe=True)
                    if restarted.returncode != 0:
                        raise InfrastructureFailure(
                            f"{transport}/{role} did not log transport restart completion")
            finally:
                for host, name in reversed(tracked):
                    with contextlib.suppress(Exception):
                        self.stop_tracked(host, name)
                for host in self.hosts.values():
                    with contextlib.suppress(Exception):
                        host.agent("control", [
                            "--path", f"{host.work}/runs/{run_tag}/control"])
                with contextlib.suppress(Exception):
                    collected = self.collect_run(run_tag)
            if collected is None:
                raise InfrastructureFailure(
                    f"failed to collect {transport} transport preflight")
            samples = 0
            events: list[dict[str, Any]] = []
            for role, host in self.hosts.items():
                trace = (collected / str(host.config["label"]) /
                         f"{role}-trace.jsonl")
                if not trace.exists():
                    raise InfrastructureFailure(
                        f"{transport}/{role} preflight trace is missing")
                for line in trace.read_text(
                        encoding="utf-8", errors="replace").splitlines():
                    try:
                        row = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if role == "client" and row.get("record") == "sample":
                        samples += 1
                    if row.get("record") == "transport_event":
                        events.append({"role": role, **row})
            fatal = [row for row in events if row.get("event") in fatal_names]
            if fatal:
                raise InfrastructureFailure(
                    f"{transport} preflight reported fatal transport events: " +
                    ", ".join(sorted({str(row.get('event')) for row in fatal})))
            if samples < 2:
                raise InfrastructureFailure(
                    f"{transport} preflight produced only {samples} client samples")
            if self.config["transports"][transport]["backend"] != "udp":
                completed = sum(row.get("event") == "qp_recovery_complete"
                                for row in events)
                if completed < 2:
                    raise InfrastructureFailure(
                        f"{transport} preflight saw only {completed} completed QP recoveries")
                record["qp_recovery_complete_events"] = completed
            record.update({
                "status": "completed",
                "finished_at": utc_now(),
                "client_samples": samples,
                "transport_event_count": len(events),
            })
            atomic_json(self.result / "manifest.json", self.manifest)

    def calibrate_network_loads(self) -> None:
        """Measure sustainable load before stopping either clock service.

        A line-rate request is used only as a saturation probe.  Measured
        capacity then defines the 25%, 50%, and 90% controls used by the
        experiment, so a slower packet generator cannot collapse all three
        requested levels into the same saturated condition.
        """
        transports = [self.args.transport] if self.args.transport else list(TRANSPORTS)
        if self.args.test:
            tests = {self.args.test}
        elif self.args.suite == "smoke":
            tests = {"free-running-noise", "steady-state"}
        else:
            tests = set(TESTS)
        modes: list[str] = []
        if "network-contention" in tests:
            modes += ["bandwidth", "pps"]
        elif tests.intersection({"directional-load", "burst-interference"}):
            modes.append("bandwidth")
        if not modes:
            return

        duration = int(self.config["network_load"].get(
            "calibration_seconds", 6))
        if duration < 2:
            raise ExperimentError("network_load.calibration_seconds must be at least 2")
        calibration: dict[str, dict[str, dict[str, Any]]] = {}
        for transport_name in transports:
            management_path = self.select_management_path(transport_name)
            calibration[transport_name] = {}
            for mode in modes:
                self.check_interrupted()
                run_tag = f"calibration-{transport_name}-{mode}"
                print(f"calibrating transport={transport_name} mode={mode}",
                      flush=True)
                for host in self.hosts.values():
                    host.run(["mkdir", "-p", f"{host.work}/runs/{run_tag}"],
                             retry_safe=True)
                load = {
                    "kind": "network",
                    "mode": mode,
                    "level": 100,
                    "direction": "bidirectional",
                    "calibration": True,
                }
                tracked: list[tuple[Host, str]] = []
                try:
                    self.start_network_load(run_tag, transport_name, load,
                                            duration, tracked)
                    self.wait_load_completion(
                        tracked, {}, timeout=float(duration + 45))
                finally:
                    for host, name in reversed(tracked):
                        with contextlib.suppress(Exception):
                            self.stop_tracked(host, name)
                collected = self.collect_run(run_tag)
                metrics = self.background_load_metrics(
                    collected, transport_name, load)
                bps = float(metrics["achieved_background_bits_per_second"])
                pps = float(metrics["achieved_background_packets_per_second"])
                if bps <= 0 or pps <= 0:
                    raise InfrastructureFailure(
                        f"{transport_name}/{mode} calibration produced a nonpositive rate")
                backend = str(self.config["transports"][transport_name].get(
                    "contention_backend", "iperf3"))
                compensation_key = (
                    "perftest_rate_compensation" if backend == "perftest_ud"
                    else "iperf_rate_compensation")
                row = {
                    "transport": transport_name,
                    "mode": mode,
                    "duration_seconds": duration,
                    "directions": 2,
                    "bits_per_second": bps,
                    "packets_per_second": pps,
                    "rate_control_compensation": float(
                        self.config["network_load"].get(compensation_key, 1.0)),
                    "run_tag": run_tag,
                    "management_path": management_path,
                    **metrics,
                }
                calibration[transport_name][mode] = row
                self.load_calibration = calibration
                self.manifest["network_load_calibration"] = calibration
                atomic_json(self.result / "manifest.json", self.manifest)
        self.load_calibration = calibration

    def inspect_condition_result(self, run_tag: str, collected: Path,
                                 metadata: dict[str, Any]) -> str:
        client_label = str(self.hosts["client"].config["label"])
        reference_label = str(self.hosts["reference"].config["label"])
        trace = collected / client_label / "client-trace.jsonl"
        if not trace.exists():
            metadata["classification"] = "TEST FAILED"
            metadata["failure_reason"] = "client trace was not produced"
            return "failed"
        samples = []
        transport_events: list[dict[str, Any]] = []
        for role, path in (
                ("client", trace),
                ("reference", collected / reference_label / "reference-trace.jsonl")):
            if not path.exists():
                metadata["classification"] = "TEST FAILED"
                metadata["failure_reason"] = f"{role} trace was not produced"
                return "failed"
            for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if role == "client" and record.get("record") == "sample":
                    samples.append(record)
                elif record.get("record") == "transport_event":
                    transport_events.append({"source_role": role, **record})
        expected, fatal = classify_transport_events(metadata, transport_events)
        metadata["transport_event_count"] = len(transport_events)
        metadata["expected_transport_events"] = expected
        metadata["fatal_transport_events"] = fatal
        if fatal:
            metadata["classification"] = "TEST FAILED"
            metadata["failure_reason"] = (
                "transport backend reported infrastructure errors: " +
                ", ".join(sorted({str(row.get('event')) for row in fatal})))
            return "failed"

        for role, label in (("client", client_label),
                            ("reference", reference_label)):
            sampler = collected / label / f"{role}-system.jsonl"
            if not sampler.exists() or not sampler.read_text(
                    encoding="utf-8", errors="replace").strip():
                metadata["classification"] = "TEST FAILED"
                metadata["failure_reason"] = f"{role} system sampler produced no data"
                return "failed"

        load = metadata.get("load")
        if isinstance(load, dict) and load.get("kind") == "cpu":
            suffix = ("cpu-load.log" if load.get("placement") == "unrelated"
                      else "numa-load.log")
            cpu_logs = list(collected.rglob(suffix))
            if len(cpu_logs) != 2 or any(
                    "successful run completed" not in path.read_text(
                        encoding="utf-8", errors="replace")
                    for path in cpu_logs):
                metadata["classification"] = "TEST FAILED"
                metadata["failure_reason"] = (
                    "one or more CPU contention generators did not report "
                    "successful completion")
                return "failed"
        if isinstance(load, dict) and load.get("kind") in ("network", "bursts") \
                and int(load.get("level", 0)) > 0:
            intervals = (sum(action.get("action") == "traffic_burst"
                             for action in metadata.get("actions", []))
                         if load.get("kind") == "bursts" else 1)
            try:
                metrics = self.background_load_metrics(
                    collected, str(metadata["transport"]), load,
                    intervals=intervals)
            except InfrastructureFailure as exc:
                metadata["classification"] = "TEST FAILED"
                metadata["failure_reason"] = str(exc)
                return "failed"
            metadata.update(metrics)
        start = int(metadata["observation_start_client_monotonic_ns"])
        end = int(metadata["observation_end_client_monotonic_ns"])
        observed = [row for row in samples
                    if start <= int(row.get("observation_monotonic_ns", 0)) <= end]
        accepted = sum(bool(row.get("accepted")) for row in observed)
        metadata["raw_samples"] = len(samples)
        metadata["observation_samples"] = len(observed)
        metadata["accepted_samples"] = accepted
        if not observed:
            metadata["classification"] = "EXPERIMENT PRODUCED A BAD RESULT"
            metadata["bad_result_reason"] = "no NTP observations in the observation window"
            return "bad_result"
        metadata["classification"] = "EXPERIMENT PRODUCED A BAD RESULT" if accepted == 0 else "VALID DATA"
        if accepted == 0:
            metadata["bad_result_reason"] = "all observed NTP samples were rejected or timed out"
            return "bad_result"
        return "completed"

    def run_condition(self, repetition: int, transport: str, condition: Condition,
                      ordinal: int) -> dict[str, Any]:
        management_path = self.select_management_path(transport)
        safe_condition = re.sub(r"[^a-zA-Z0-9_.-]", "_", condition.name)
        run_tag = (f"rep{repetition:03d}-{transport}-{condition.test}-"
                   f"{safe_condition}-c{ordinal:03d}")
        record: dict[str, Any] = {
            "run_tag": run_tag,
            "repetition": repetition,
            "transport": transport,
            "management_path": management_path,
            "test": condition.test,
            "condition": condition.name,
            "duration_seconds": condition.duration,
            "discipline": condition.discipline,
            "load": condition.load,
            "clock_offset_seconds": condition.clock_offset,
            "frequency_error_ppm": condition.frequency_ppm,
            "drop_percent": condition.drop_percent,
            "burst_drop": condition.burst_drop,
            "failure_injection": condition.failure,
            "baseline_reference_minus_client_ns": (
                self.current_alignment.get("verified_reference_minus_client_ns")
                if self.current_alignment else None),
            "baseline_frequency_correction_ppm": (
                float(self.client_baseline["frequency_ppm"])
                if self.client_baseline else None),
            "started_at": utc_now(),
            "status": "running",
            "actions": [],
        }
        if (condition.load and
                condition.load.get("kind") in ("network", "bursts") and
                int(condition.load.get("level", 0)) > 0):
            mode = str(condition.load["mode"])
            capacity = self.load_calibration.get(transport, {}).get(mode)
            if capacity is None:
                raise InfrastructureFailure(
                    f"no {mode} load calibration exists for {transport}")
            direction_fraction = (1.0 if condition.load.get("direction") ==
                                  "bidirectional" else 0.5)
            level_fraction = float(condition.load["level"]) / 100.0
            record["load_calibration"] = capacity
            record["requested_background_bits_per_second"] = (
                float(capacity["bits_per_second"]) * direction_fraction *
                level_fraction)
            record["requested_background_packets_per_second"] = (
                float(capacity["packets_per_second"]) * direction_fraction *
                level_fraction)
        self.manifest["conditions"].append(record)
        atomic_json(self.result / "manifest.json", self.manifest)
        tracked: list[tuple[Host, str]] = []
        daemon_names: dict[str, str] = {}
        daemon_pids: dict[str, int] = {}
        load_entries: list[tuple[Host, str]] = []
        config_paths: dict[str, str] = {}
        collected: Path | None = None
        condition_failure: Exception | None = None
        try:
            self.restore_client_clock_baseline()
            config_paths = self.upload_configs(run_tag, transport)
            reference_name, reference_pid = self.start_daemon(
                run_tag, transport, condition, "reference", config_paths["reference"])
            daemon_names["reference"] = reference_name
            daemon_pids["reference"] = reference_pid
            tracked.append((self.hosts["reference"], reference_name))
            self.wait_ready(self.hosts["reference"],
                            f"{self.hosts['reference'].work}/runs/{run_tag}/reference-ntpd.log",
                            reference_name)

            if condition.clock_offset is not None:
                self.hosts["client"].agent("clock", ["--clockctl",
                    self.hosts["client"].clockctl, "offset-seconds",
                    str(condition.clock_offset)])
                self.record_action(record, "clock_offset",
                                   seconds=condition.clock_offset)
            if condition.frequency_ppm is not None:
                self.hosts["client"].agent("clock", ["--clockctl",
                    self.hosts["client"].clockctl, "add-frequency-ppm",
                    str(condition.frequency_ppm)])
                self.record_action(record, "frequency_error",
                                   ppm=condition.frequency_ppm)

            client_name, client_pid = self.start_daemon(
                run_tag, transport, condition, "client", config_paths["client"])
            daemon_names["client"] = client_name
            daemon_pids["client"] = client_pid
            tracked.append((self.hosts["client"], client_name))
            self.wait_ready(self.hosts["client"],
                            f"{self.hosts['client'].work}/runs/{run_tag}/client-ntpd.log",
                            client_name)

            settle = int(self.config["experiment"]["settle_seconds"])
            if condition.test == "free-running-noise":
                settle = min(2, settle)
            if condition.test in ("clock-offset-recovery", "frequency-error-recovery"):
                settle = 0
            total_sampler_duration = settle + condition.duration
            self.start_samplers(run_tag, transport, total_sampler_duration,
                                daemon_pids, daemon_names, tracked)

            if condition.failure == "connectivity-restoration":
                self.execute_failure(run_tag, transport, condition, config_paths,
                                     daemon_names, daemon_pids, "early")
                self.record_action(record, "connectivity_disabled")
            if settle:
                self.wait_interval(settle, daemon_names)

            record["observation_start_unix_ns"] = time.time_ns()
            start_clock = self.hosts["client"].clock_snapshot()
            record["observation_start_client_monotonic_ns"] = start_clock["monotonic_ns"]
            if condition.load and condition.load["kind"] == "cpu":
                before = len(tracked)
                self.start_cpu_load(run_tag, transport, condition, tracked)
                load_entries.extend(tracked[before:])
            elif condition.load and condition.load["kind"] == "network":
                before = len(tracked)
                self.start_network_load(run_tag, transport, condition.load,
                                        condition.duration, tracked)
                load_entries.extend(tracked[before:])

            start = time.monotonic()
            next_health = start
            failure_middle_done = False
            failure_late_done = False
            next_burst = start
            burst_index = 0
            while time.monotonic() - start < condition.duration:
                self.check_interrupted()
                elapsed = time.monotonic() - start
                if condition.load and condition.load["kind"] == "bursts" and \
                        time.monotonic() >= next_burst:
                    on = int(self.config["network_load"]["burst_on_seconds"])
                    before = len(tracked)
                    self.start_network_load(run_tag, transport, condition.load, on,
                                            tracked, burst_index)
                    load_entries.extend(tracked[before:])
                    self.record_action(record, "traffic_burst",
                                       index=burst_index, seconds=on)
                    burst_index += 1
                    # Anchor the next interval after group startup so SSH and
                    # process-launch latency cannot consume the quiet gap.
                    next_burst = (time.monotonic() + on +
                                  int(self.config["network_load"][
                                      "burst_off_seconds"]))
                if condition.failure and not failure_middle_done and \
                        elapsed >= condition.duration / 3:
                    self.execute_failure(run_tag, transport, condition, config_paths,
                                         daemon_names, daemon_pids, "middle")
                    self.record_action(record, str(condition.failure),
                                       phase="middle")
                    failure_middle_done = True
                if condition.failure and not failure_late_done and \
                        elapsed >= 2 * condition.duration / 3:
                    self.execute_failure(run_tag, transport, condition, config_paths,
                                         daemon_names, daemon_pids, "late")
                    if condition.failure == "temporary-connectivity-loss":
                        self.record_action(record, "connectivity_restored")
                    failure_late_done = True
                if time.monotonic() >= next_health:
                    self.daemon_health(daemon_names)
                    next_health = time.monotonic() + 2.0
                time.sleep(0.2)
            record["observation_end_unix_ns"] = time.time_ns()
            end_clock = self.hosts["client"].clock_snapshot()
            record["observation_end_client_monotonic_ns"] = end_clock["monotonic_ns"]
            self.daemon_health(daemon_names)
            if load_entries:
                self.wait_load_completion(load_entries, daemon_names)
            record["status"] = "collecting"
        except (InfrastructureFailure, TopologyFailure, ExperimentError) as exc:
            record["status"] = "failed"
            record["classification"] = "TEST FAILED"
            record["failure_reason"] = str(exc)
            condition_failure = exc
        finally:
            for host, name in reversed(tracked):
                self.stop_tracked(host, name)
            for role, host in self.hosts.items():
                with contextlib.suppress(Exception):
                    host.agent("control", ["--path", f"{host.work}/runs/{run_tag}/control"])
            with contextlib.suppress(Exception):
                collected = self.collect_run(run_tag)
            with contextlib.suppress(Exception):
                self.restore_client_clock_baseline()

        if record["status"] != "failed" and collected is not None:
            result = self.inspect_condition_result(run_tag, collected, record)
            record["status"] = result
        elif record["status"] != "failed":
            record["status"] = "failed"
            record["classification"] = "TEST FAILED"
            record["failure_reason"] = "failed to collect remote run directory"
        record["finished_at"] = utc_now()
        local_meta = self.result / "raw" / "conditions"
        local_meta.mkdir(parents=True, exist_ok=True)
        atomic_json(local_meta / f"{run_tag}.json", record)
        atomic_json(self.result / "manifest.json", self.manifest)
        if self.args.fail_fast and record["status"] == "failed":
            if condition_failure is not None:
                raise condition_failure
            raise InfrastructureFailure(str(record.get(
                "failure_reason", f"condition {run_tag} failed validation")))
        return record

    def run_suite(self) -> None:
        if self.args.resume:
            transports = list(self.manifest.get("selected_transports", []))
            tests = list(self.manifest.get("selected_tests", []))
            repetitions = int(self.manifest.get("repetitions", 0))
            seed = int(self.manifest.get("random_seed", 0))
            if not transports or not tests or repetitions < 1:
                raise ExperimentError("resume manifest lacks its selected suite")
        else:
            transports = [self.args.transport] if self.args.transport else list(TRANSPORTS)
            if self.args.test:
                tests = [self.args.test]
            elif self.args.suite == "smoke":
                tests = ["free-running-noise", "steady-state"]
            else:
                tests = list(TESTS)
            repetitions = self.args.repeat or (1 if self.args.suite == "smoke" else
                int(self.config["experiment"]["repetitions"]))
            seed = self.args.seed if self.args.seed is not None else int(
                self.config["experiment"]["random_seed"])
        self.manifest["random_seed"] = seed
        self.manifest["repetitions"] = repetitions
        self.manifest["selected_transports"] = transports
        self.manifest["selected_tests"] = tests
        conditions_per_transport = sum(
            len(conditions_for(test, self.config)) for test in tests)
        conditions_per_repetition = len(transports) * conditions_per_transport
        existing = list(self.manifest.get("conditions", []))
        if len(existing) % conditions_per_repetition:
            raise ExperimentError(
                "resume is supported only at a completed repetition boundary")
        completed_repetitions = len(existing) // conditions_per_repetition
        if completed_repetitions > repetitions:
            raise ExperimentError("resume manifest contains too many repetitions")

        # Validate that the retained rows are exactly the deterministic prefix
        # implied by seed, transport randomization, tests, and config.
        expected_prefix: list[tuple[int, str, str, str]] = []
        for repetition in range(1, completed_repetitions + 1):
            repetition_seed = seed + repetition - 1
            order = list(transports)
            random.Random(repetition_seed).shuffle(order)
            for transport in order:
                for test in tests:
                    for condition in conditions_for(test, self.config):
                        expected_prefix.append(
                            (repetition, transport, test, condition.name))
        for ordinal, (row, expected) in enumerate(
                zip(existing, expected_prefix, strict=True), 1):
            actual = (int(row.get("repetition", 0)), row.get("transport"),
                      row.get("test"), row.get("condition"))
            if actual != expected or row.get("status") not in (
                    "completed", "bad_result"):
                raise ExperimentError(
                    f"resume prefix mismatch at condition {ordinal}: "
                    f"expected {expected}, found {actual}/{row.get('status')}")

        order_path = self.result / "run-order.json"
        orders = (json.loads(order_path.read_text(encoding="utf-8"))
                  if order_path.is_file() else [])
        if len(orders) != completed_repetitions:
            raise ExperimentError(
                "run-order.json does not match completed repetition prefix")
        ordinal = len(existing)
        self.manifest["resume_start_ordinal"] = ordinal + 1
        atomic_json(self.result / "manifest.json", self.manifest)
        for repetition in range(completed_repetitions + 1, repetitions + 1):
            repetition_seed = seed + repetition - 1
            order = list(transports)
            random.Random(repetition_seed).shuffle(order)
            alignment = self.establish_client_baseline(repetition)
            orders.append({"repetition": repetition, "seed": repetition_seed,
                           "transport_order": order,
                           "clock_baseline_verification_ns":
                               alignment["verified_reference_minus_client_ns"]})
            atomic_json(self.result / "run-order.json", orders)
            for transport in order:
                for test in tests:
                    for condition in conditions_for(test, self.config):
                        ordinal += 1
                        print(f"[{ordinal}] repetition={repetition} transport={transport} "
                              f"test={test} condition={condition.name}", flush=True)
                        self.run_condition(repetition, transport, condition, ordinal)

    def cleanup(self) -> None:
        if not self.cleanup_needed:
            return
        cleanup: dict[str, Any] = {}
        for key, host in self.hosts.items():
            try:
                arguments = ["--state", host.state_path, "--clockctl", host.clockctl,
                             "--grace", "5"]
                if key == "reference":
                    arguments.append("--skip-clock")
                outcome = host.agent(
                    "restore", arguments, check=False, timeout=180,
                    retry_safe=True)
                status = host.agent("status", ["--state", host.state_path],
                                    check=False, retry_safe=True).stdout
                rdma_resources = host.run(
                    ["rdma", "resource", "show"], check=False,
                    retry_safe=True).stdout
                full_state = json.loads(status) if status.strip() else None
                if full_state is not None:
                    atomic_json(self.result / "raw" /
                                f"{host.config['label']}-agent-state.json",
                                full_state)
                    state_summary = {
                        "restored": full_state.get("restored"),
                        "restore_errors": full_state.get("restore_errors", []),
                        "process_count": len(full_state.get("processes", {})),
                        "event_count": len(full_state.get("events", [])),
                    }
                else:
                    state_summary = None
                cleanup[key] = {
                    "returncode": outcome.returncode,
                    "stdout": outcome.stdout,
                    "stderr": outcome.stderr,
                    "state": state_summary,
                    "rdma_resources_after_cleanup": rdma_resources,
                }
            except Exception as exc:
                cleanup[key] = {"returncode": 1, "error": str(exc)}
            finally:
                # The work root is unique to this invocation and all useful
                # logs have already been copied into results/.  Remove it so
                # builds, registered memory helpers, and state journals do
                # not accumulate on either host.
                if (host.work.startswith("/tmp/openntpd-experiment-") and
                        host.work.count("/") == 2):
                    try:
                        removal = host.run(["rm", "-rf", "--", host.work],
                                           sudo=True, check=False, timeout=180,
                                           retry_safe=True)
                    except Exception as exc:
                        cleanup[key]["returncode"] = 1
                        cleanup[key]["remote_tree_removed"] = False
                        cleanup[key]["remote_removal_stderr"] = str(exc)
                    else:
                        cleanup[key]["remote_tree_removed"] = removal.returncode == 0
                        if removal.returncode != 0:
                            cleanup[key]["returncode"] = 1
                            cleanup[key]["remote_removal_stderr"] = removal.stderr
                else:
                    cleanup[key]["returncode"] = 1
                    cleanup[key]["remote_tree_removed"] = False
                    cleanup[key]["remote_removal_stderr"] = (
                        f"refused unsafe remote work path: {host.work}")
        self.manifest["cleanup"] = cleanup
        self.cleanup_needed = False
        atomic_json(self.result / "manifest.json", self.manifest)


def argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="experiment.toml")
    parser.add_argument("--suite", choices=("full", "smoke"), default="full")
    parser.add_argument("--transport", choices=TRANSPORTS)
    parser.add_argument("--test", choices=TESTS)
    parser.add_argument("--repeat", type=int)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--build", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--install", action="store_true",
                        help="stage-install into the invocation's remote /tmp directory")
    parser.add_argument("--inventory-only", action="store_true")
    parser.add_argument("--fail-fast", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--resume", metavar="RESULT_DIRECTORY",
                        help="resume a cleanup-certified invocation at a repetition boundary")
    return parser


def main() -> int:
    args = argument_parser().parse_args()
    if args.repeat is not None and args.repeat < 1:
        raise SystemExit("--repeat must be positive")
    experiment = Experiment.create(args)

    def interrupt(_signum: int, _frame: Any) -> None:
        experiment.interrupted = True

    old_handlers = {sig: signal.signal(sig, interrupt)
                    for sig in (signal.SIGINT, signal.SIGTERM)}
    exit_code = 0
    failure: Exception | None = None
    try:
        print(f"experiment_id={experiment.experiment_id}", flush=True)
        print(f"results={experiment.result}", flush=True)
        experiment.setup_hosts()
        experiment.collect_inventory()
        experiment.validate_topology()
        if not args.inventory_only:
            experiment.preflight_transport_restarts()
            experiment.calibrate_network_loads()
            experiment.snapshot_and_prepare()
            experiment.run_suite()
    except KeyboardInterrupt as exc:
        failure = exc
        experiment.update_manifest(status="interrupted", failure="interrupted")
        exit_code = 130
    except Exception as exc:
        failure = exc
        experiment.update_manifest(status="failed", failure=str(exc))
        print(f"TEST FAILED: {exc}", file=sys.stderr, flush=True)
        exit_code = 2
    finally:
        experiment.cleanup()
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)

    if not args.inventory_only:
        try:
            from experiment.analyze import analyze
            if failure is None:
                experiment.update_manifest(status="analyzing")
            counts = analyze(experiment.result,
                             str(experiment.hosts["reference"].config["label"]),
                             str(experiment.hosts["client"].config["label"]))
            experiment.manifest["analysis"] = counts
        except Exception as exc:
            experiment.manifest["analysis_error"] = str(exc)
            if failure is None:
                print(f"TEST FAILED during analysis: {exc}", file=sys.stderr)
                exit_code = 2
    cleanup_failed = any(value.get("returncode", 1) != 0
                         for value in experiment.manifest.get("cleanup", {}).values())
    condition_failed = any(row.get("status") == "failed"
                           for row in experiment.manifest.get("conditions", []))
    if cleanup_failed:
        experiment.manifest["warnings"].append("One or more host restoration steps failed.")
        exit_code = 2
    if condition_failed:
        exit_code = 2
    if exit_code == 0:
        experiment.manifest["status"] = "inventory_complete" if args.inventory_only else "complete"
    elif experiment.interrupted:
        experiment.manifest["status"] = "interrupted"
    else:
        experiment.manifest["status"] = "failed"
    experiment.manifest["finished_at"] = utc_now()
    atomic_json(experiment.result / "manifest.json", experiment.manifest)
    print(f"result_directory={experiment.result}", flush=True)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
