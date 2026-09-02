"""Dependency-free analysis and SVG plotting for the transport experiment."""

from __future__ import annotations

import csv
import gzip
import json
import math
from pathlib import Path
import re
import statistics
from typing import Any, Callable, Iterable


COLORS = {"udp10": "#4c78a8", "udp100": "#f58518",
          "uudp100": "#54a24b", "ib40": "#e45756"}


def finite(values: Iterable[Any]) -> list[float]:
    result = []
    for value in values:
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(number):
            result.append(number)
    return result


def quantile(values: list[float], probability: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = probability * (len(ordered) - 1)
    low = math.floor(position)
    high = math.ceil(position)
    fraction = position - low
    return ordered[low] * (1 - fraction) + ordered[high] * fraction


def regression(x: list[float], y: list[float]) -> tuple[float, float, list[float]]:
    if len(x) < 2 or len(y) != len(x):
        return math.nan, math.nan, [math.nan for _ in y]
    origin = x[0]
    centered = [value - origin for value in x]
    mean_x = statistics.fmean(centered)
    mean_y = statistics.fmean(y)
    denominator = sum((value - mean_x) ** 2 for value in centered)
    slope = (sum((a - mean_x) * (b - mean_y) for a, b in zip(centered, y)) /
             denominator) if denominator else 0.0
    intercept = mean_y - slope * mean_x
    residuals = [b - (intercept + slope * a) for a, b in zip(centered, y)]
    return intercept, slope, residuals


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    result = []
    if not path.exists():
        return result
    with path.open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            try:
                result.append(json.loads(line))
            except json.JSONDecodeError:
                result.append({"record": "parse_error", "raw": line.rstrip()})
    return result


def condition_metadata(result: Path) -> dict[str, dict[str, Any]]:
    values = {}
    for path in (result / "raw" / "conditions").glob("*.json"):
        values[path.stem] = json.loads(path.read_text(encoding="utf-8"))
    return values


def collect_records(result: Path, reference_label: str, client_label: str
                    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    metadata = condition_metadata(result)
    observations: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for run_directory in sorted((result / "logs").glob("rep*-c*")):
        run_tag = run_directory.name
        meta = metadata.get(run_tag, {})
        servers = [row for row in load_jsonl(
            run_directory / reference_label / "reference-trace.jsonl")
                   if row.get("record") == "server_exchange"]
        by_token: dict[str, list[dict[str, Any]]] = {}
        for row in servers:
            by_token.setdefault(str(row.get("query_token")), []).append(row)
        clients = load_jsonl(run_directory / client_label / "client-trace.jsonl")
        for row in clients:
            if row.get("record") == "transport_event":
                continue
            if row.get("record") != "sample":
                continue
            server = None
            candidates = by_token.get(str(row.get("query_token")), [])
            if candidates:
                server = candidates.pop(0)
            observation = {"run_tag": run_tag, **row}
            observation["in_observation_window"] = (
                int(meta.get("observation_start_client_monotonic_ns", 0)) <=
                int(row.get("observation_monotonic_ns", 0)) <=
                int(meta.get("observation_end_client_monotonic_ns", 2**64 - 1)))
            if server:
                observation.update({
                    "t2_unix_ns_exact": server.get("t2_unix_ns"),
                    "t3_unix_ns_exact": server.get("t3_unix_ns"),
                    "t2_monotonic_ns_server": server.get("t2_monotonic_ns"),
                    "t3_monotonic_ns_server": server.get("t3_monotonic_ns"),
                    "server_processing_ns_exact": server.get("server_processing_ns"),
                })
                exact = (row.get("t1_unix_ns"), server.get("t2_unix_ns"),
                         server.get("t3_unix_ns"), row.get("t4_unix_ns"))
                if all(value is not None for value in exact):
                    t1, t2, t3, t4 = (int(value) for value in exact)
                    delay_ns = (t4 - t1) - (t3 - t2)
                    # Keep twice the offset as an integer because an NTP
                    # four-timestamp estimate can land on a half nanosecond.
                    offset_twice_ns = (t2 - t1) + (t3 - t4)
                    observation["rtt_ns_exact"] = delay_ns
                    observation["clock_offset_twice_ns_exact"] = offset_twice_ns
                    observation["rtt_seconds"] = delay_ns / 1e9
                    observation["clock_offset_seconds"] = offset_twice_ns / 2e9
                    observation["server_processing_seconds"] = (t3 - t2) / 1e9
            observations.append(observation)
        for role, label, filename in (
                ("reference", reference_label, "reference-trace.jsonl"),
                ("client", client_label, "client-trace.jsonl")):
            for row in load_jsonl(run_directory / label / filename):
                if row.get("record") == "transport_event":
                    # Keep the explicit source even for older traces whose
                    # metadata did not include a role field.
                    events.append({"run_tag": run_tag, "source_role": role, **row})
    return observations, events


def write_csv_gz(path: Path, rows: list[dict[str, Any]]) -> None:
    fields = sorted({key for row in rows for key in row})
    with gzip.open(path, "wt", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=fields, extrasaction="ignore", lineterminator="\n"
        )
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def parse_achieved_load(run_directory: Path) -> tuple[float | None, float | None]:
    # index identifies a simultaneous load interval (or one burst).  Sum the
    # two independent directions within an interval, then report the maximum
    # achieved interval rather than summing sequential bursts.
    groups: dict[int, list[tuple[float | None, float | None]]] = {}
    for path in run_directory.rglob("iperf-client-*.log"):
        text = path.read_text(encoding="utf-8", errors="replace")
        file_bps: list[float] = []
        file_pps: list[float] = []
        try:
            value, _ = json.JSONDecoder().raw_decode(text[text.index("{"):])
        except (ValueError, json.JSONDecodeError):
            continue
        pending = [value.get("end", {})]
        while pending:
            node = pending.pop()
            if isinstance(node, dict):
                if node.get("bits_per_second") is not None:
                    file_bps.append(float(node["bits_per_second"]))
                    if node.get("packets") is not None and node.get("seconds"):
                        file_pps.append(
                            float(node["packets"]) / float(node["seconds"]))
                pending.extend(node.values())
            elif isinstance(node, list):
                pending.extend(node)
        match = re.search(r"iperf-client-(\d+)", path.name)
        index = int(match.group(1)) if match else 0
        groups.setdefault(index, []).append((max(file_bps) if file_bps else None,
                                              max(file_pps) if file_pps else None))
    for path in run_directory.rglob("ib-load-client-*.log"):
        text = path.read_text(encoding="utf-8", errors="replace")
        file_bps: list[float] = []
        file_pps: list[float] = []
        table_header = False
        for line in text.splitlines():
            if "BW average" in line and "MsgRate" in line:
                table_header = True
                continue
            if not table_header:
                continue
            fields = line.split()
            if len(fields) < 5 or not fields[0].isdigit() or not fields[1].isdigit():
                continue
            try:
                # With --report_gbits the final two standard perftest
                # columns are average Gbit/s and message rate in Mpps.
                file_bps.append(float(fields[-2]) * 1e9)
                file_pps.append(float(fields[-1]) * 1e6)
            except ValueError:
                continue
        match = re.search(r"ib-load-client-(\d+)", path.name)
        index = int(match.group(1)) if match else 0
        groups.setdefault(index, []).append((max(file_bps) if file_bps else None,
                                              max(file_pps) if file_pps else None))
    aggregate_bps = [sum(value for value, _ in rows if value is not None)
                     for rows in groups.values()
                     if any(value is not None for value, _ in rows)]
    aggregate_pps = [sum(value for _, value in rows if value is not None)
                     for rows in groups.values()
                     if any(value is not None for _, value in rows)]
    return (max(aggregate_bps) if aggregate_bps else None,
            max(aggregate_pps) if aggregate_pps else None)


def stable_convergence(times_ns: list[int], values: list[float], target: float,
                       tolerance: float, hold: int = 3,
                       origin_ns: int | None = None) -> float | None:
    if len(times_ns) != len(values) or len(values) < hold:
        return None
    origin = times_ns[0] if origin_ns is None else origin_ns
    for index in range(len(values) - hold + 1):
        if all(abs(value - target) <= tolerance
               for value in values[index:index + hold]):
            return max(0.0, (times_ns[index] - origin) / 1e9)
    return None


def oscillation_metrics(values: list[float], target: float,
                        deadband: float) -> tuple[float | None, int]:
    if not values:
        return None, 0
    initial_delta = values[0] - target
    initial_sign = 1 if initial_delta > deadband else -1 if initial_delta < -deadband else 0
    overshoot = 0.0
    signs: list[int] = []
    for value in values:
        delta = value - target
        sign = 1 if delta > deadband else -1 if delta < -deadband else 0
        if sign:
            signs.append(sign)
        if initial_sign and sign == -initial_sign:
            overshoot = max(overshoot, abs(delta))
    changes = sum(left != right for left, right in zip(signs, signs[1:]))
    return overshoot, changes


def parse_clock_adjustments(run_directory: Path) -> dict[str, Any]:
    slews: list[float] = []
    steps: list[float] = []
    for path in run_directory.rglob("client-ntpd.log"):
        text = path.read_text(encoding="utf-8", errors="replace")
        slews.extend(float(value) for value in re.findall(
            r"adjusting local clock by ([+-]?(?:\d+(?:\.\d*)?|\.\d+))s", text))
        steps.extend(float(value) for value in re.findall(
            r"set local clock to .*?\(offset ([+-]?(?:\d+(?:\.\d*)?|\.\d+))s\)",
            text))
    return {
        "clock_slew_count": len(slews),
        "clock_step_count": len(steps),
        "maximum_absolute_slew_seconds": max((abs(value) for value in slews), default=None),
        "maximum_absolute_step_seconds": max((abs(value) for value in steps), default=None),
    }


def summarize(result: Path, observations: list[dict[str, Any]],
              events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    metadata = condition_metadata(result)
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in observations:
        if row.get("in_observation_window"):
            grouped.setdefault(str(row["run_tag"]), []).append(row)
    events_by_run: dict[str, list[dict[str, Any]]] = {}
    for event in events:
        events_by_run.setdefault(str(event.get("run_tag")), []).append(event)
    summaries = []
    for run_tag, meta in sorted(metadata.items()):
        rows = grouped.get(run_tag, [])
        accepted = [row for row in rows if row.get("accepted") is True]
        accepted.sort(key=lambda row: int(row.get("observation_monotonic_ns", 0)))
        rtt = finite(row.get("rtt_seconds") for row in accepted)
        offsets = finite(row.get("clock_offset_seconds") for row in accepted)
        times_ns = [int(row["observation_monotonic_ns"]) for row in accepted
                    if row.get("observation_monotonic_ns") is not None]
        if times_ns and offsets and len(times_ns) == len(offsets):
            seconds = [(value - times_ns[0]) / 1e9 for value in times_ns]
            _, slope, residual = regression(seconds, offsets)
        else:
            slope, residual = math.nan, []
        absolute = [abs(value) for value in residual]
        frequency = finite(row.get("frequency_correction_ppm") for row in accepted)
        filtered = finite(row.get("filtered_offset_seconds") for row in accepted)
        jitter = finite(row.get("peer_jitter_seconds") for row in accepted)
        dispersion = finite(row.get("peer_dispersion_seconds") for row in accepted)
        processing = finite((float(row["server_processing_ns_exact"]) / 1e9
                             if row.get("server_processing_ns_exact") is not None
                             else row.get("server_processing_seconds")) for row in accepted)
        achieved_bps, achieved_pps = parse_achieved_load(result / "logs" / run_tag)
        load_meta = meta.get("load")
        if (isinstance(load_meta, dict) and
                load_meta.get("kind") in ("network", "bursts") and
                int(load_meta.get("level", 0)) == 0):
            achieved_bps, achieved_pps = 0.0, 0.0
        run_events = events_by_run.get(run_tag, [])
        daemon_states = [bool(row.get("daemon_synced")) for row in accepted]
        summary = {
            "repetition": meta.get("repetition"),
            "transport": meta.get("transport"),
            "test": meta.get("test"),
            "condition": meta.get("condition"),
            "classification": meta.get("classification"),
            "sample_count": len(rows),
            "accepted_count": len(accepted),
            "rejected_count": len(rows) - len(accepted),
            "rejected_rate": ((len(rows) - len(accepted)) / len(rows)) if rows else None,
            "minimum_rtt_seconds": min(rtt) if rtt else None,
            "median_rtt_seconds": quantile(rtt, 0.5),
            "p95_rtt_seconds": quantile(rtt, 0.95),
            "p99_rtt_seconds": quantile(rtt, 0.99),
            "p99_9_rtt_seconds": quantile(rtt, 0.999),
            "rms_offset_residual_seconds": (math.sqrt(statistics.fmean(v * v for v in residual))
                                             if residual else None),
            "median_absolute_offset_residual_seconds": quantile(absolute, 0.5),
            "p95_absolute_offset_residual_seconds": quantile(absolute, 0.95),
            "p99_absolute_offset_residual_seconds": quantile(absolute, 0.99),
            "p99_9_absolute_offset_residual_seconds": quantile(absolute, 0.999),
            "fitted_relative_frequency_error_seconds_per_second": slope if math.isfinite(slope) else None,
            "fitted_relative_frequency_error_ppm": slope * 1e6 if math.isfinite(slope) else None,
            "median_measured_offset_seconds": quantile(offsets, 0.5),
            "p95_absolute_measured_offset_seconds": quantile(sorted(abs(v) for v in offsets), 0.95),
            "initial_measured_offset_seconds": offsets[0] if offsets else None,
            "final_measured_offset_seconds": offsets[-1] if offsets else None,
            "maximum_absolute_measured_offset_seconds": max((abs(v) for v in offsets), default=None),
            "median_filtered_offset_seconds": quantile(filtered, 0.5),
            "final_filtered_offset_seconds": filtered[-1] if filtered else None,
            "median_peer_jitter_seconds": quantile(jitter, 0.5),
            "p95_peer_jitter_seconds": quantile(jitter, 0.95),
            "median_peer_dispersion_seconds": quantile(dispersion, 0.5),
            "median_server_processing_seconds": quantile(processing, 0.5),
            "final_frequency_correction_ppm": frequency[-1] if frequency else None,
            "median_frequency_correction_ppm": quantile(frequency, 0.5),
            "achieved_background_bits_per_second": achieved_bps,
            "achieved_background_packets_per_second": achieved_pps,
            "requested_background_bits_per_second": meta.get(
                "requested_background_bits_per_second"),
            "requested_background_packets_per_second": meta.get(
                "requested_background_packets_per_second"),
            "daemon_sync_loss_count": sum(left and not right
                                            for left, right in zip(daemon_states,
                                                                   daemon_states[1:])),
            "daemon_reacquisition_count": sum(not left and right
                                               for left, right in zip(daemon_states,
                                                                      daemon_states[1:])),
            "transport_event_count": len(run_events),
            "injected_drop_count": sum(row.get("event") == "injected_drop"
                                        for row in run_events),
        }
        summary.update(parse_clock_adjustments(result / "logs" / run_tag))

        if meta.get("test") == "clock-offset-recovery" and times_ns and offsets:
            actions = meta.get("actions", [])
            origin = int(actions[0].get("client_monotonic_ns", times_ns[0])) \
                if actions else times_ns[0]
            summary["convergence_time_seconds"] = stable_convergence(
                times_ns, offsets, 0.0, 0.001, origin_ns=origin)
            overshoot, oscillations = oscillation_metrics(offsets, 0.0, 0.001)
            summary["overshoot_seconds"] = overshoot
            summary["oscillation_count"] = oscillations
        else:
            summary["convergence_time_seconds"] = None
            summary["overshoot_seconds"] = None
            summary["oscillation_count"] = None

        baseline_frequency = meta.get("baseline_frequency_correction_ppm")
        if (meta.get("test") == "frequency-error-recovery" and times_ns and frequency
                and baseline_frequency is not None):
            target_frequency = float(baseline_frequency)
            errors = [value - target_frequency for value in frequency]
            actions = meta.get("actions", [])
            origin = int(actions[0].get("client_monotonic_ns", times_ns[0])) \
                if actions else times_ns[0]
            summary["frequency_convergence_time_seconds"] = stable_convergence(
                times_ns, frequency, target_frequency, 1.0, origin_ns=origin)
            injected = abs(float(meta.get("frequency_error_ppm") or 0.0))
            detection_delta = max(0.5, injected * 0.05)
            initial_error = errors[0]
            detected = [time_ns for time_ns, error in zip(times_ns, errors)
                        if abs(error) <= max(0.0, abs(initial_error) - detection_delta)]
            summary["frequency_detection_time_seconds"] = (
                max(0.0, (detected[0] - origin) / 1e9) if detected else None)
            summary["final_frequency_error_ppm"] = errors[-1]
        else:
            summary["frequency_convergence_time_seconds"] = None
            summary["frequency_detection_time_seconds"] = None
            summary["final_frequency_error_ppm"] = None

        if meta.get("test") == "burst-interference" and rtt and offsets:
            summary["rtt_excursion_over_median_seconds"] = max(rtt) - (quantile(rtt, 0.5) or 0.0)
            median_offset = quantile(offsets, 0.5) or 0.0
            summary["maximum_offset_excursion_seconds"] = max(
                abs(value - median_offset) for value in offsets)
        else:
            summary["rtt_excursion_over_median_seconds"] = None
            summary["maximum_offset_excursion_seconds"] = None
        actions = meta.get("actions", [])
        if actions and accepted:
            action_time = int(actions[-1].get("client_monotonic_ns", 0))
            post = [row for row in accepted
                    if int(row.get("observation_monotonic_ns", 0)) >= action_time]
            summary["accepted_samples_after_last_action"] = len(post)
            summary["reacquisition_seconds"] = (
                (int(post[0]["observation_monotonic_ns"]) - action_time) / 1e9
                if post else None)
        else:
            summary["accepted_samples_after_last_action"] = None
            summary["reacquisition_seconds"] = None
        summaries.append(summary)
    return summaries


def svg_plot(path: Path, title: str, groups: dict[str, list[tuple[float, float]]],
             x_label: str, y_label: str, *, scatter: bool = False,
             x_floor: float | None = None,
             y_limits: tuple[float, float] | None = None) -> None:
    width, height = 1000, 620
    left, right, top, bottom = 90, 30, 55, 75
    points = [point for values in groups.values() for point in values
              if all(math.isfinite(v) for v in point)]
    if points:
        xs, ys = zip(*points)
        xmin, xmax, ymin, ymax = min(xs), max(xs), min(ys), max(ys)
        if xmin == xmax:
            xmin, xmax = xmin - 0.5, xmax + 0.5
        if ymin == ymax:
            ymin, ymax = ymin - 0.5, ymax + 0.5
    else:
        xmin, xmax, ymin, ymax = 0.0, 1.0, 0.0, 1.0
    xpad = (xmax - xmin) * 0.03
    xmin, xmax = xmin - xpad, xmax + xpad
    if x_floor is not None:
        xmin = max(x_floor, xmin)
    if y_limits is None:
        ypad = (ymax - ymin) * 0.05
        ymin, ymax = ymin - ypad, ymax + ypad
    else:
        ymin, ymax = y_limits

    def sx(value: float) -> float:
        return left + (value - xmin) / (xmax - xmin) * (width - left - right)

    def sy(value: float) -> float:
        return height - bottom - (value - ymin) / (ymax - ymin) * (height - top - bottom)

    body = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
            f'viewBox="0 0 {width} {height}">',
            '<rect width="100%" height="100%" fill="white"/>',
            f'<text x="{width/2}" y="30" text-anchor="middle" font-size="20">{title}</text>',
            f'<line x1="{left}" y1="{height-bottom}" x2="{width-right}" y2="{height-bottom}" stroke="#333"/>',
            f'<line x1="{left}" y1="{top}" x2="{left}" y2="{height-bottom}" stroke="#333"/>']
    for tick in range(6):
        x = xmin + (xmax - xmin) * tick / 5
        y = ymin + (ymax - ymin) * tick / 5
        body += [f'<text x="{sx(x):.1f}" y="{height-bottom+22}" text-anchor="middle" font-size="11">{x:.3g}</text>',
                 f'<text x="{left-8}" y="{sy(y)+4:.1f}" text-anchor="end" font-size="11">{y:.3g}</text>']
    body += [f'<text x="{width/2}" y="{height-20}" text-anchor="middle">{x_label}</text>',
             f'<text x="20" y="{height/2}" text-anchor="middle" transform="rotate(-90 20 {height/2})">{y_label}</text>']
    legend_x = width - right - 130
    for index, (name, values) in enumerate(groups.items()):
        color = COLORS.get(name, "#777")
        valid = [(x, y) for x, y in values if math.isfinite(x) and math.isfinite(y)]
        if scatter:
            for x, y in valid[::max(1, len(valid) // 1500)]:
                body.append(f'<circle cx="{sx(x):.2f}" cy="{sy(y):.2f}" r="2" fill="{color}" opacity="0.55"/>')
        elif valid:
            poly = " ".join(f"{sx(x):.2f},{sy(y):.2f}" for x, y in valid)
            body.append(f'<polyline points="{poly}" fill="none" stroke="{color}" stroke-width="2"/>')
        ly = top + 18 + index * 20
        body += [f'<line x1="{legend_x}" y1="{ly}" x2="{legend_x+22}" y2="{ly}" stroke="{color}" stroke-width="3"/>',
                 f'<text x="{legend_x+28}" y="{ly+4}" font-size="12">{name}</text>']
    if not points:
        body.append(f'<text x="{width/2}" y="{height/2}" text-anchor="middle">No valid observations</text>')
    body.append("</svg>")
    path.write_text("\n".join(body), encoding="utf-8")


def signed_symlog(value: float, linear_threshold: float) -> float:
    """Map signed values to a linear center with logarithmic tails."""
    if linear_threshold <= 0:
        raise ValueError("linear_threshold must be positive")
    magnitude = abs(value)
    if magnitude <= linear_threshold:
        transformed = magnitude / linear_threshold
    else:
        transformed = 1.0 + math.log10(magnitude / linear_threshold)
    return math.copysign(transformed, value)


def format_signed_seconds(value: float) -> str:
    if value == 0:
        return "0"
    sign = "+" if value > 0 else "−"
    magnitude = abs(value)
    if magnitude >= 1:
        return f"{sign}{magnitude:.3g} s"
    if magnitude >= 1e-3:
        return f"{sign}{magnitude * 1e3:.3g} ms"
    return f"{sign}{magnitude * 1e6:.3g} µs"


def svg_recovery_plot(
        path: Path,
        panels: list[tuple[str, str,
                           dict[str, list[list[tuple[float, float]]]]]]) -> None:
    """Draw clock recovery without collapsing unlike offsets onto one axis.

    The modest slew and startup-step conditions differ by nearly three orders
    of magnitude.  A single scatter plot makes the slew unreadable and plots
    repeated, nearly identical samples directly on top of one another.  Use a
    row per condition and a column per transport instead.  Thin paths retain
    every repetition; the heavier path is the per-second median trajectory.
    """
    width, height = 1000, 680
    left, right, top, bottom = 96, 22, 96, 58
    column_gap, row_gap = 16, 68
    names = list(COLORS)
    column_width = (width - left - right - column_gap * (len(names) - 1)) / len(names)
    row_height = (height - top - bottom - row_gap * (len(panels) - 1)) / len(panels)

    all_points = [point for _, _, groups in panels for runs in groups.values()
                  for run in runs for point in run
                  if all(math.isfinite(value) for value in point)]
    xmax = max((point[0] for point in all_points), default=1.0)
    xmax = max(1.0, xmax * 1.02)

    def median_track(runs: list[list[tuple[float, float]]]) -> list[tuple[float, float]]:
        valid_runs = [
            [(x, y) for x, y in run if math.isfinite(x) and math.isfinite(y)]
            for run in runs
        ]
        valid_runs = [run for run in valid_runs if run]
        if not valid_runs:
            return []
        # Compare the same sample ordinal in every repetition.  Time-bin
        # medians can otherwise become single-run values at the chart edge
        # when nominal one-second observations straddle a rounding boundary.
        common_length = min(len(run) for run in valid_runs)
        return [
            (statistics.median(run[index][0] for run in valid_runs),
             statistics.median(run[index][1] for run in valid_runs))
            for index in range(common_length)
        ]

    body = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="{width / 2}" y="27" text-anchor="middle" font-size="20" '
        'font-family="system-ui, sans-serif" font-weight="650">Recovery from deliberate clock offset</text>',
        f'<text x="{width / 2}" y="49" text-anchor="middle" font-size="10" '
        'font-family="system-ui, sans-serif" fill="#555">thin paths: individual repetitions · heavy path: per-second median · startup-step y-axis: signed symlog</text>',
    ]
    for column, name in enumerate(names):
        x0 = left + column * (column_width + column_gap)
        body.append(
            f'<text x="{x0 + column_width / 2:.1f}" y="75" text-anchor="middle" '
            f'font-size="13" font-family="ui-monospace, monospace" font-weight="700" '
            f'fill="{COLORS[name]}">{name}</text>')

    for row, (condition, y_label, groups) in enumerate(panels):
        y0 = top + row * (row_height + row_gap)
        use_symlog = condition == "120 s startup step"
        linear_threshold = 100e-6
        values = [y for runs in groups.values() for run in runs for _, y in run
                  if math.isfinite(y)]
        if values:
            raw_ymin, raw_ymax = min(values), max(values)
            if raw_ymin == raw_ymax:
                raw_ymin, raw_ymax = raw_ymin - 0.5, raw_ymax + 0.5
        else:
            raw_ymin, raw_ymax = -1.0, 1.0
        if use_symlog:
            raw_ymin, raw_ymax = min(raw_ymin, 0.0), max(raw_ymax, 0.0)
            ymin = signed_symlog(raw_ymin, linear_threshold)
            ymax = signed_symlog(raw_ymax, linear_threshold)
            padding = (ymax - ymin) * 0.04
        else:
            ymin, ymax = raw_ymin, raw_ymax
            padding = (ymax - ymin) * 0.06
        ymin, ymax = ymin - padding, ymax + padding

        def sx(value: float, column: int) -> float:
            x0 = left + column * (column_width + column_gap)
            return x0 + value / xmax * column_width

        def sy(value: float) -> float:
            axis_value = (signed_symlog(value, linear_threshold)
                          if use_symlog else value)
            return y0 + row_height - (axis_value - ymin) / (ymax - ymin) * row_height

        condition_label = condition
        axis_label = y_label
        if use_symlog:
            condition_label += " · linear within ±100 µs, logarithmic outside"
            axis_label = "measured relative offset (signed symlog)"

        body += [
            f'<text x="{left}" y="{y0 - 9:.1f}" font-size="12" '
            f'font-family="system-ui, sans-serif" font-weight="650">{condition_label}</text>',
            f'<text x="19" y="{y0 + row_height / 2:.1f}" text-anchor="middle" '
            f'transform="rotate(-90 19 {y0 + row_height / 2:.1f})" font-size="11" '
            f'font-family="system-ui, sans-serif">{axis_label}</text>',
        ]
        if use_symlog:
            tick_values = [
                (value, format_signed_seconds(value))
                for value in (-1e-3, -100e-6, 0.0, 100e-6, 1e-3,
                              1e-2, 1e-1, 1.0, 10.0, 100.0)
                if ymin <= signed_symlog(value, linear_threshold) <= ymax
            ]
        else:
            tick_values = [
                (ymin + (ymax - ymin) * tick / 4,
                 f"{ymin + (ymax - ymin) * tick / 4:.3g}")
                for tick in range(5)
            ]
        for value, label in tick_values:
            tick_y = sy(value)
            body.append(
                f'<text x="{left - 8}" y="{tick_y + 4:.1f}" text-anchor="end" '
                f'font-size="10" font-family="system-ui, sans-serif" fill="#555">{label}</text>')
            for column in range(len(names)):
                x0 = left + column * (column_width + column_gap)
                body.append(
                    f'<line x1="{x0:.1f}" y1="{tick_y:.1f}" '
                    f'x2="{x0 + column_width:.1f}" y2="{tick_y:.1f}" '
                    'stroke="#e6e6e6" stroke-width="1"/>')
        if raw_ymin <= 0 <= raw_ymax:
            for column in range(len(names)):
                x0 = left + column * (column_width + column_gap)
                body.append(
                    f'<line x1="{x0:.1f}" y1="{sy(0):.1f}" '
                    f'x2="{x0 + column_width:.1f}" y2="{sy(0):.1f}" '
                    'stroke="#999" stroke-width="1" stroke-dasharray="4 4"/>')

        for column, name in enumerate(names):
            x0 = left + column * (column_width + column_gap)
            body += [
                f'<line x1="{x0:.1f}" y1="{y0 + row_height:.1f}" '
                f'x2="{x0 + column_width:.1f}" y2="{y0 + row_height:.1f}" stroke="#333"/>',
                f'<line x1="{x0:.1f}" y1="{y0:.1f}" x2="{x0:.1f}" '
                f'y2="{y0 + row_height:.1f}" stroke="#333"/>',
            ]
            for tick in range(4):
                elapsed = xmax * tick / 3
                tick_x = sx(elapsed, column)
                body += [
                    f'<line x1="{tick_x:.1f}" y1="{y0:.1f}" x2="{tick_x:.1f}" '
                    f'y2="{y0 + row_height:.1f}" stroke="#f0f0f0"/>',
                    f'<text x="{tick_x:.1f}" y="{y0 + row_height + 17:.1f}" '
                    f'text-anchor="middle" font-size="9" font-family="system-ui, sans-serif" '
                    f'fill="#555">{elapsed:.0f}</text>',
                ]
            runs = groups.get(name, [])
            color = COLORS[name]
            for run in runs:
                valid = [(x, y) for x, y in run if math.isfinite(x) and math.isfinite(y)]
                if len(valid) > 1:
                    points = " ".join(f"{sx(x, column):.2f},{sy(y):.2f}" for x, y in valid)
                    body.append(
                        f'<polyline points="{points}" fill="none" stroke="{color}" '
                        'stroke-width="1.2" opacity="0.24"/>')
            median = median_track(runs)
            if len(median) > 1:
                points = " ".join(f"{sx(x, column):.2f},{sy(y):.2f}" for x, y in median)
                body.append(
                    f'<polyline points="{points}" fill="none" stroke="{color}" '
                    'stroke-width="2.8" stroke-linecap="round" stroke-linejoin="round"/>')
        if not values:
            body.append(
                f'<text x="{width / 2}" y="{y0 + row_height / 2}" text-anchor="middle" '
                'font-family="system-ui, sans-serif">No valid observations</text>')

    body += [
        f'<text x="{(left + width - right) / 2:.1f}" y="{height - 13}" '
        'text-anchor="middle" font-size="11" font-family="system-ui, sans-serif">elapsed since first sample (s)</text>',
        '</svg>',
    ]
    path.write_text("\n".join(body), encoding="utf-8")


def svg_directional_plot(
        path: Path, groups: dict[str, list[tuple[float, float]]]) -> None:
    """Plot repeated directional-load measurements and their fitted slopes."""
    width, height = 1000, 640
    left, right, top, bottom = 92, 255, 82, 82
    plot_right, plot_bottom = width - right, height - bottom
    values = [y for points in groups.values() for _, y in points if math.isfinite(y)]
    if values:
        ymin, ymax = min(values), max(values)
        if ymin == ymax:
            ymin, ymax = ymin - 0.5, ymax + 0.5
    else:
        ymin, ymax = -1.0, 1.0
    padding = (ymax - ymin) * 0.08
    ymin, ymax = ymin - padding, ymax + padding

    def sx(value: float) -> float:
        return left + (value + 1.12) / 2.24 * (plot_right - left)

    def sy(value: float) -> float:
        return plot_bottom - (value - ymin) / (ymax - ymin) * (plot_bottom - top)

    body = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="{width / 2}" y="28" text-anchor="middle" font-size="20" '
        'font-family="system-ui, sans-serif" font-weight="650">Directional load changes the estimated offset</text>',
        f'<text x="{(left + plot_right) / 2:.1f}" y="51" text-anchor="middle" font-size="11" '
        'font-family="system-ui, sans-serif" fill="#555">fit: measured offset = intercept + slope × normalized load direction</text>',
        f'<line x1="{left}" y1="{plot_bottom}" x2="{plot_right}" y2="{plot_bottom}" stroke="#333"/>',
        f'<line x1="{left}" y1="{top}" x2="{left}" y2="{plot_bottom}" stroke="#333"/>',
    ]
    for tick in range(6):
        value = ymin + (ymax - ymin) * tick / 5
        y = sy(value)
        body += [
            f'<line x1="{left}" y1="{y:.1f}" x2="{plot_right}" y2="{y:.1f}" stroke="#e8e8e8"/>',
            f'<text x="{left - 9}" y="{y + 4:.1f}" text-anchor="end" font-size="10" '
            f'font-family="system-ui, sans-serif" fill="#555">{value:.4g}</text>',
        ]
    labels = [(-1, "reference → client"), (0, "bidirectional"), (1, "client → reference")]
    for x, label in labels:
        px = sx(x)
        body += [
            f'<line x1="{px:.1f}" y1="{top}" x2="{px:.1f}" y2="{plot_bottom}" stroke="#ededed"/>',
            f'<text x="{px:.1f}" y="{plot_bottom + 20}" text-anchor="middle" font-size="10" '
            f'font-family="system-ui, sans-serif">{label}</text>',
            f'<text x="{px:.1f}" y="{plot_bottom + 36}" text-anchor="middle" font-size="9" '
            f'font-family="system-ui, sans-serif" fill="#666">{x:+d}</text>',
        ]
    body += [
        f'<text x="{(left + plot_right) / 2:.1f}" y="{height - 13}" text-anchor="middle" '
        'font-size="11" font-family="system-ui, sans-serif">normalized direction of background traffic</text>',
        f'<text x="20" y="{(top + plot_bottom) / 2:.1f}" text-anchor="middle" '
        f'transform="rotate(-90 20 {(top + plot_bottom) / 2:.1f})" font-size="11" '
        'font-family="system-ui, sans-serif">measured relative offset (µs)</text>',
    ]
    legend_x = plot_right + 27
    for index, name in enumerate(COLORS):
        color = COLORS[name]
        points = [(x, y) for x, y in groups.get(name, [])
                  if math.isfinite(x) and math.isfinite(y)]
        medians = []
        for x in (-1, 0, 1):
            category = [y for px, y in points if px == x]
            if category:
                medians.append((float(x), statistics.median(category)))
        if len(medians) >= 2:
            xs = [x for x, _ in medians]
            ys = [y for _, y in medians]
            mean_x, mean_y = statistics.fmean(xs), statistics.fmean(ys)
            denominator = sum((x - mean_x) ** 2 for x in xs)
            slope = sum((x - mean_x) * (y - mean_y) for x, y in medians) / denominator
            intercept = mean_y - slope * mean_x
            body.append(
                f'<line x1="{sx(-1):.2f}" y1="{sy(intercept - slope):.2f}" '
                f'x2="{sx(1):.2f}" y2="{sy(intercept + slope):.2f}" '
                f'stroke="{color}" stroke-width="2.6"/>')
            for x, y in medians:
                body.append(
                    f'<rect x="{sx(x) - 3.3:.2f}" y="{sy(y) - 3.3:.2f}" width="6.6" height="6.6" '
                    f'fill="white" stroke="{color}" stroke-width="2"/>')
        else:
            slope = math.nan
        by_x: dict[float, int] = {}
        for x, y in points:
            ordinal = by_x.get(x, 0)
            by_x[x] = ordinal + 1
            jitter = (-0.04, 0.0, 0.04)[ordinal % 3]
            body.append(
                f'<circle cx="{sx(x + jitter):.2f}" cy="{sy(y):.2f}" r="2.2" '
                f'fill="{color}" opacity="0.42"/>')
        legend_y = top + 19 + index * 61
        body += [
            f'<line x1="{legend_x}" y1="{legend_y}" x2="{legend_x + 25}" y2="{legend_y}" '
            f'stroke="{color}" stroke-width="3"/>',
            f'<text x="{legend_x + 33}" y="{legend_y + 4}" font-size="12" '
            f'font-family="ui-monospace, monospace" font-weight="700">{name}</text>',
            f'<text x="{legend_x}" y="{legend_y + 22}" font-size="10" '
            f'font-family="system-ui, sans-serif" fill="#555">slope {slope:+.1f} µs / direction unit</text>',
        ]
    body += [
        f'<text x="{legend_x}" y="{top + 280}" font-size="10" font-family="system-ui, sans-serif" fill="#555">dots: repetitions</text>',
        f'<text x="{legend_x}" y="{top + 297}" font-size="10" font-family="system-ui, sans-serif" fill="#555">squares: condition medians</text>',
        '</svg>',
    ]
    path.write_text("\n".join(body), encoding="utf-8")


def svg_burst_plot(path: Path,
                   groups: dict[str, list[list[tuple[float, float]]]],
                   bands: list[tuple[float, float]]) -> None:
    """Plot baseline-relative clock movement with traffic intervals visible."""
    width, height = 1000, 680
    left, right, top, bottom = 84, 24, 82, 57
    column_gap, row_gap = 42, 52
    panel_width = (width - left - right - column_gap) / 2
    panel_height = (height - top - bottom - row_gap) / 2
    points = [point for runs in groups.values() for run in runs for point in run
              if all(math.isfinite(value) for value in point)]
    xmax = max((x for x, _ in points), default=1.0) * 1.02
    values = [y for _, y in points]
    if values:
        ymin, ymax = min(values), max(values)
        if ymin == ymax:
            ymin, ymax = ymin - 0.5, ymax + 0.5
    else:
        ymin, ymax = -1.0, 1.0
    padding = (ymax - ymin) * 0.06
    ymin, ymax = ymin - padding, ymax + padding

    def median_track(runs: list[list[tuple[float, float]]]) -> list[tuple[float, float]]:
        bins: dict[int, list[tuple[float, float]]] = {}
        for run in runs:
            for x, y in run:
                bins.setdefault(round(x), []).append((x, y))
        return [(statistics.median(x for x, _ in bins[index]),
                 statistics.median(y for _, y in bins[index]))
                for index in sorted(bins)]

    body = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="{width / 2}" y="27" text-anchor="middle" font-size="20" '
        'font-family="system-ui, sans-serif" font-weight="650">Clock-offset excursion during traffic bursts</text>',
        f'<text x="{width / 2}" y="49" text-anchor="middle" font-size="11" '
        'font-family="system-ui, sans-serif" fill="#555">gray bands: measured load intervals · thin paths: repetitions · heavy path: median</text>',
    ]
    for index, name in enumerate(COLORS):
        row, column = divmod(index, 2)
        x0 = left + column * (panel_width + column_gap)
        y0 = top + row * (panel_height + row_gap)

        def sx(value: float) -> float:
            return x0 + value / xmax * panel_width

        def sy(value: float) -> float:
            return y0 + panel_height - (value - ymin) / (ymax - ymin) * panel_height

        body.append(
            f'<text x="{x0 + panel_width / 2:.1f}" y="{y0 - 10:.1f}" text-anchor="middle" '
            f'font-size="13" font-family="ui-monospace, monospace" font-weight="700" '
            f'fill="{COLORS[name]}">{name}</text>')
        for start, end in bands:
            body.append(
                f'<rect x="{sx(start):.2f}" y="{y0:.2f}" width="{max(0.0, sx(end) - sx(start)):.2f}" '
                f'height="{panel_height:.2f}" fill="#d9d9d9" opacity="0.62"/>')
        for tick in range(5):
            value = ymin + (ymax - ymin) * tick / 4
            y = sy(value)
            body.append(
                f'<line x1="{x0:.1f}" y1="{y:.1f}" x2="{x0 + panel_width:.1f}" y2="{y:.1f}" '
                'stroke="#e8e8e8"/>')
            if column == 0:
                body.append(
                    f'<text x="{left - 8}" y="{y + 4:.1f}" text-anchor="end" font-size="9" '
                    f'font-family="system-ui, sans-serif" fill="#555">{value:.4g}</text>')
        if ymin <= 0 <= ymax:
            body.append(
                f'<line x1="{x0:.1f}" y1="{sy(0):.1f}" x2="{x0 + panel_width:.1f}" y2="{sy(0):.1f}" '
                'stroke="#777" stroke-dasharray="4 4"/>')
        body += [
            f'<line x1="{x0}" y1="{y0 + panel_height}" x2="{x0 + panel_width}" '
            f'y2="{y0 + panel_height}" stroke="#333"/>',
            f'<line x1="{x0}" y1="{y0}" x2="{x0}" y2="{y0 + panel_height}" stroke="#333"/>',
        ]
        for tick in range(5):
            elapsed = xmax * tick / 4
            x = sx(elapsed)
            body.append(
                f'<text x="{x:.1f}" y="{y0 + panel_height + 16:.1f}" text-anchor="middle" '
                f'font-size="9" font-family="system-ui, sans-serif" fill="#555">{elapsed:.0f}</text>')
        runs = groups.get(name, [])
        for run in runs:
            if len(run) > 1:
                data = " ".join(f"{sx(x):.2f},{sy(y):.2f}" for x, y in run)
                body.append(
                    f'<polyline points="{data}" fill="none" stroke="{COLORS[name]}" '
                    'stroke-width="1.2" opacity="0.25"/>')
        median = median_track(runs)
        if len(median) > 1:
            data = " ".join(f"{sx(x):.2f},{sy(y):.2f}" for x, y in median)
            body.append(
                f'<polyline points="{data}" fill="none" stroke="{COLORS[name]}" '
                'stroke-width="2.8" stroke-linejoin="round" stroke-linecap="round"/>')
    body += [
        f'<text x="18" y="{height / 2:.1f}" text-anchor="middle" '
        f'transform="rotate(-90 18 {height / 2:.1f})" font-size="11" '
        'font-family="system-ui, sans-serif">change from each run\'s pre-burst median offset (µs)</text>',
        f'<text x="{(left + width - right) / 2:.1f}" y="{height - 12}" text-anchor="middle" '
        'font-size="11" font-family="system-ui, sans-serif">elapsed since first sample (s)</text>',
        '</svg>',
    ]
    path.write_text("\n".join(body), encoding="utf-8")


def make_plots(result: Path, observations: list[dict[str, Any]],
               summaries: list[dict[str, Any]]) -> None:
    accepted = [row for row in observations if row.get("accepted") is True and
                row.get("in_observation_window")]
    by_transport = {name: [row for row in accepted if row.get("transport") == name]
                    for name in COLORS}

    def elapsed_rows(rows: list[dict[str, Any]], field: str,
                     *, test: str, condition: str | None = None,
                     scale: float = 1.0) -> list[tuple[float, float]]:
        result_rows: list[tuple[float, float]] = []
        by_run: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            if row.get("test") != test or (condition is not None and
                                            row.get("condition") != condition):
                continue
            by_run.setdefault(str(row.get("run_tag")), []).append(row)
        for run_rows in by_run.values():
            run_rows.sort(key=lambda row: int(row.get("observation_monotonic_ns", 0)))
            if not run_rows:
                continue
            origin = int(run_rows[0]["observation_monotonic_ns"])
            for row in run_rows:
                try:
                    value = float(row[field]) * scale
                except (KeyError, TypeError, ValueError):
                    continue
                result_rows.append(((int(row["observation_monotonic_ns"]) - origin) / 1e9,
                                    value))
        return result_rows

    def elapsed_runs(rows: list[dict[str, Any]], field: str, *, test: str,
                     condition: str, scale: float) -> list[list[tuple[float, float]]]:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            if row.get("test") == test and row.get("condition") == condition:
                grouped.setdefault(str(row.get("run_tag")), []).append(row)
        runs: list[list[tuple[float, float]]] = []
        for run_rows in grouped.values():
            run_rows.sort(key=lambda row: int(row.get("observation_monotonic_ns", 0)))
            if not run_rows:
                continue
            origin = int(run_rows[0]["observation_monotonic_ns"])
            points: list[tuple[float, float]] = []
            for row in run_rows:
                try:
                    value = float(row[field]) * scale
                except (KeyError, TypeError, ValueError):
                    continue
                points.append(((int(row["observation_monotonic_ns"]) - origin) / 1e9,
                               value))
            if points:
                runs.append(points)
        return runs

    rtt_cdf = {}
    offset_cdf = {}
    residual_scatter = {}
    offset_time = {}
    frequency_time = {}
    for name, rows in by_transport.items():
        baseline_rows = [row for row in rows if row.get("test") == "free-running-noise"]
        rtt = sorted(finite(row.get("rtt_seconds") for row in baseline_rows))
        rtt_cdf[name] = [(value * 1e6, (i + 1) / len(rtt)) for i, value in enumerate(rtt)] if rtt else []
        residual_values: list[float] = []
        residual_pairs: list[tuple[float, float]] = []
        by_run: dict[str, list[dict[str, Any]]] = {}
        for row in baseline_rows:
            by_run.setdefault(str(row.get("run_tag")), []).append(row)
        for run_rows in by_run.values():
            run_rows.sort(key=lambda row: int(row.get("observation_monotonic_ns", 0)))
            offsets = finite(row.get("clock_offset_seconds") for row in run_rows)
            times = finite(row.get("observation_monotonic_ns") for row in run_rows)
            if len(offsets) != len(times) or not offsets:
                continue
            relative = [(value - times[0]) / 1e9 for value in times]
            _, _, residual = regression(relative, offsets)
            residual_values.extend(abs(value) * 1e6 for value in residual)
            residual_pairs.extend((float(row.get("rtt_seconds", math.nan)) * 1e6,
                                   value * 1e6)
                                  for row, value in zip(run_rows, residual))
        ordered = sorted(residual_values)
        offset_cdf[name] = [(value, (i + 1) / len(ordered))
                            for i, value in enumerate(ordered)] if ordered else []
        residual_scatter[name] = residual_pairs
        offset_time[name] = elapsed_rows(rows, "clock_offset_seconds",
                                         test="steady-state", scale=1e6)
        frequency_time[name] = elapsed_rows(rows, "frequency_correction_ppm",
                                            test="steady-state")
    plots = result / "plots"
    svg_plot(plots / "rtt-cdf.svg", "RTT CDF", rtt_cdf, "RTT (µs)",
             "cumulative probability", y_limits=(0.0, 1.0))
    svg_plot(plots / "offset-residual-cdf.svg", "Offset-estimator residual CDF",
             offset_cdf, "absolute residual (µs)", "cumulative probability",
             x_floor=0.0, y_limits=(0.0, 1.0))
    svg_plot(plots / "offset-residual-vs-rtt.svg", "Offset residual vs RTT",
             residual_scatter, "RTT (µs)", "residual (µs)", scatter=True)
    svg_plot(plots / "clock-offset-vs-time.svg", "Measured relative clock offset vs time",
             offset_time, "elapsed (s)", "offset (µs)", scatter=True)
    svg_plot(plots / "frequency-correction-vs-time.svg", "Frequency correction vs time",
             frequency_time, "elapsed (s)", "frequency correction (ppm)", scatter=True)

    directional = {name: [] for name in COLORS}
    cpu = {name: [] for name in COLORS}
    for row in summaries:
        value = row.get("median_measured_offset_seconds")
        if value is None:
            continue
        if row.get("test") == "directional-load":
            mapping = {"reference-to-client": -1, "bidirectional": 0, "client-to-reference": 1}
            directional[row["transport"]].append((mapping.get(row["condition"], 0), value * 1e6))
        if row.get("test") == "cpu-contention":
            mapping = {"idle": 0, "unrelated-cores": 1, "nic-numa-cpu-memory": 2}
            residual = row.get("rms_offset_residual_seconds")
            if residual is not None:
                cpu[row["transport"]].append((mapping.get(row["condition"], 0),
                                               float(residual) * 1e6))
    svg_directional_plot(plots / "offset-vs-directional-load.svg", directional)
    svg_plot(plots / "cpu-memory-contention.svg", "CPU/memory contention comparison",
             cpu, "condition (0 idle, 1 unrelated, 2 NIC NUMA)",
             "RMS offset-estimator residual (µs)", scatter=True)

    burst = {name: [] for name in COLORS}
    burst_rtt = {name: [] for name in COLORS}
    burst_runs = {name: [] for name in COLORS}
    burst_band_samples: dict[int, list[tuple[float, float]]] = {}
    recovery = {name: [] for name in COLORS}
    modest_recovery = {name: [] for name in COLORS}
    large_recovery = {name: [] for name in COLORS}
    modest_recovery_runs = {name: [] for name in COLORS}
    large_recovery_runs = {name: [] for name in COLORS}
    frequency_recovery = {name: [] for name in COLORS}
    for name, rows in by_transport.items():
        burst[name] = elapsed_rows(rows, "clock_offset_seconds",
                                   test="burst-interference", scale=1e6)
        burst_rtt[name] = elapsed_rows(rows, "rtt_seconds",
                                       test="burst-interference", scale=1e6)
        run_groups: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            if row.get("test") == "burst-interference":
                run_groups.setdefault(str(row.get("run_tag")), []).append(row)
        metadata = condition_metadata(result)
        for run_tag, run_rows in run_groups.items():
            run_rows.sort(key=lambda row: int(row.get("observation_monotonic_ns", 0)))
            if not run_rows:
                continue
            origin = int(run_rows[0]["observation_monotonic_ns"])
            actions = metadata.get(run_tag, {}).get("actions", [])
            action_times = [int(action.get("client_monotonic_ns", 0)) for action in actions
                            if action.get("action") == "traffic_burst"]
            first_action = min(action_times) if action_times else 2**64 - 1
            baseline = finite(row.get("clock_offset_seconds") for row in run_rows
                              if int(row.get("observation_monotonic_ns", 0)) < first_action)
            if not baseline:
                baseline = finite(row.get("clock_offset_seconds") for row in run_rows[:3])
            if not baseline:
                continue
            center = statistics.median(baseline)
            points = []
            for row in run_rows:
                try:
                    elapsed = (int(row["observation_monotonic_ns"]) - origin) / 1e9
                    offset = (float(row["clock_offset_seconds"]) - center) * 1e6
                except (KeyError, TypeError, ValueError):
                    continue
                points.append((elapsed, offset))
            if points:
                burst_runs[name].append(points)
            for action in actions:
                if action.get("action") != "traffic_burst":
                    continue
                start = (int(action.get("client_monotonic_ns", origin)) - origin) / 1e9
                end = start + float(action.get("seconds", 0))
                burst_band_samples.setdefault(int(action.get("index", 0)), []).append((start, end))
        recovery[name] = elapsed_rows(rows, "clock_offset_seconds",
                                      test="clock-offset-recovery", scale=1e6)
        modest_recovery[name] = elapsed_rows(
            rows, "clock_offset_seconds", test="clock-offset-recovery",
            condition="modest-slew", scale=1e6)
        large_recovery[name] = elapsed_rows(
            rows, "clock_offset_seconds", test="clock-offset-recovery",
            condition="large-startup-step", scale=1e6)
        modest_recovery_runs[name] = elapsed_runs(
            rows, "clock_offset_seconds", test="clock-offset-recovery",
            condition="modest-slew", scale=1e3)
        large_recovery_runs[name] = elapsed_runs(
            rows, "clock_offset_seconds", test="clock-offset-recovery",
            condition="large-startup-step", scale=1.0)
        frequency_recovery[name] = elapsed_rows(
            rows, "frequency_correction_ppm", test="frequency-error-recovery")
    burst_bands = [(statistics.median(start for start, _ in samples),
                    statistics.median(end for _, end in samples))
                   for _, samples in sorted(burst_band_samples.items())]
    svg_burst_plot(plots / "synchronization-through-bursts.svg", burst_runs, burst_bands)
    svg_plot(plots / "burst-rtt-vs-time.svg", "RTT through traffic bursts",
             burst_rtt, "elapsed (s)", "RTT (µs)", scatter=True)
    svg_recovery_plot(
        plots / "clock-offset-recovery.svg",
        [("250 ms slew", "measured relative offset (ms)", modest_recovery_runs),
         ("120 s startup step", "measured relative offset (s)", large_recovery_runs)])
    svg_plot(plots / "clock-offset-recovery-modest.svg", "Recovery from modest clock offset",
             modest_recovery, "elapsed (s)", "offset (µs)", scatter=True)
    svg_recovery_plot(
        plots / "clock-offset-recovery-large.svg",
        [("120 s startup step", "measured relative offset", large_recovery_runs)])
    svg_plot(plots / "frequency-error-recovery.svg", "Recovery from injected frequency error",
             frequency_recovery, "elapsed (s)", "frequency correction (ppm)", scatter=True)


def report(result: Path, summaries: list[dict[str, Any]], manifest: dict[str, Any]) -> None:
    completed = sum(row.get("status") == "completed" for row in manifest.get("conditions", []))
    failed = sum(row.get("status") == "failed" for row in manifest.get("conditions", []))
    bad = sum(row.get("status") == "bad_result" for row in manifest.get("conditions", []))
    def aggregate(transport: str, test: str, field: str,
                  condition: str | None = None) -> float | None:
        values = finite(row.get(field) for row in summaries
                        if row.get("transport") == transport and
                        row.get("test") == test and
                        (condition is None or row.get("condition") == condition))
        return statistics.median(values) if values else None

    def aggregate_maximum(transport: str, test: str, field: str,
                          condition: str | None = None) -> float | None:
        values = finite(row.get(field) for row in summaries
                        if row.get("transport") == transport and
                        row.get("test") == test and
                        (condition is None or row.get("condition") == condition))
        return max(values) if values else None

    def number(value: float | None, scale: float = 1.0, digits: int = 3) -> str:
        return "n/a" if value is None else f"{value * scale:.{digits}f}"

    cleanup_ok = all(value.get("returncode") == 0 and
                     value.get("state", {}).get("restored") is True
                     for value in manifest.get("cleanup", {}).values())
    lines = [
        "# OpenNTPD four-transport experiment",
        "",
        f"Experiment ID: `{manifest['experiment_id']}`",
        "",
        f"Conditions with valid data: {completed}; test failures: {failed}; bad experimental results: {bad}.",
        "",
        "This experiment has no external timing reference. Each offset-estimator residual is one measured "
        "relative clock offset minus the value predicted at that time by the fitted free-running drift line. "
        "It measures scatter around that trend, not absolute UTC accuracy.",
        "",
        "All T1–T4 values use software `CLOCK_REALTIME` timestamps placed at equivalent transport "
        "submission/receive boundaries. Hardware timestamps are not used. `rain` is placed near "
        "`butterfly` once per repetition before measured conditions; that SSH midpoint placement is "
        "metadata, not an NTP observation.",
        "",
        f"Host restoration status: **{'complete' if cleanup_ok else 'FAILED'}**.",
        "",
        "## Artifacts",
        "",
        "- `raw/observations.csv.gz`: per-exchange T1–T4 records and OpenNTPD state.",
        "- `raw/transport-events.csv.gz`: socket, CQ, ring, drop, and recovery events.",
        "- `summaries/summary.csv`: one row per repetition × transport × test × condition.",
        "- `plots/`: common-axis SVG comparisons.",
        "- `logs/`: complete daemon, load-generator, system-sampler, and orchestration logs.",
        "",
        "## Free-running measurement noise",
        "",
        "Median across complete repetitions after fitting and subtracting `offset(t) = a + b*t` "
        "within each condition:",
        "",
        "| transport | min RTT µs | median RTT µs | p95 | p99 | p99.9 | RMS residual µs | p99.9 abs residual µs | fitted frequency ppm |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name in COLORS:
        values = [aggregate(name, "free-running-noise", field) for field in (
            "minimum_rtt_seconds", "median_rtt_seconds", "p95_rtt_seconds",
            "p99_rtt_seconds", "p99_9_rtt_seconds", "rms_offset_residual_seconds",
            "p99_9_absolute_offset_residual_seconds",
            "fitted_relative_frequency_error_ppm")]
        lines.append(f"| {name} | " + " | ".join(
            number(value, 1e6) if index < 7 else number(value)
            for index, value in enumerate(values)) + " |")

    lines += ["", "## Steady-state synchronization", "",
              "| transport | measured offset µs | filtered offset µs | frequency ppm | jitter µs | dispersion µs | rejected rate | sync losses |",
              "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for name in COLORS:
        lines.append(
            f"| {name} | {number(aggregate(name, 'steady-state', 'median_measured_offset_seconds'), 1e6)} | "
            f"{number(aggregate(name, 'steady-state', 'median_filtered_offset_seconds'), 1e6)} | "
            f"{number(aggregate(name, 'steady-state', 'median_frequency_correction_ppm'))} | "
            f"{number(aggregate(name, 'steady-state', 'median_peer_jitter_seconds'), 1e6)} | "
            f"{number(aggregate(name, 'steady-state', 'median_peer_dispersion_seconds'), 1e6)} | "
            f"{number(aggregate(name, 'steady-state', 'rejected_rate'), digits=6)} | "
            f"{number(aggregate(name, 'steady-state', 'daemon_sync_loss_count'), digits=0)} |")

    lines += ["", "## Recovery", "",
              "Clock convergence means three consecutive accepted samples within 1 ms of zero; "
              "frequency convergence means three samples within 1 ppm of the saved baseline. "
              "Overshoot and sign reversals are maxima across repetitions; sign reversals "
              "ignore samples inside a ±1 ms deadband.",
              "",
              "| transport | clock condition | median convergence s | maximum overshoot µs | maximum sign reversals |",
              "|---|---|---:|---:|---:|"]
    for name in COLORS:
        for condition in ("modest-slew", "large-startup-step"):
            lines.append(
                f"| {name} | {condition} | "
                f"{number(aggregate(name, 'clock-offset-recovery', 'convergence_time_seconds', condition))} | "
                f"{number(aggregate_maximum(name, 'clock-offset-recovery', 'overshoot_seconds', condition), 1e6)} | "
                f"{number(aggregate_maximum(name, 'clock-offset-recovery', 'oscillation_count', condition), digits=0)} |")

    calibration = manifest.get("network_load_calibration", {})
    lines += ["", "## Network-load calibration", "",
              "Saturation probes ran before clock-service changes. Their measured rates "
              "defined the subsequent 25%, 50%, and 90% controls.", "",
              "| transport | mode | calibrated Gbit/s | calibrated Mpps |",
              "|---|---|---:|---:|"]
    for name in COLORS:
        for mode in ("bandwidth", "pps"):
            row = calibration.get(name, {}).get(mode, {})
            lines.append(
                f"| {name} | {mode} | "
                f"{number(row.get('bits_per_second'), 1e-9)} | "
                f"{number(row.get('packets_per_second'), 1e-6)} |")

    lines += ["", "## Achieved background load", "",
              "| transport | maximum Gbit/s | maximum Mpps |",
              "|---|---:|---:|"]
    for name in COLORS:
        bps = finite(row.get("achieved_background_bits_per_second") for row in summaries
                     if row.get("transport") == name)
        pps = finite(row.get("achieved_background_packets_per_second") for row in summaries
                     if row.get("transport") == name)
        lines.append(f"| {name} | {number(max(bps) if bps else None, 1e-9)} | "
                     f"{number(max(pps) if pps else None, 1e-6)} |")

    topology = json.loads((result / "topology-validation.json").read_text(
        encoding="utf-8")) if (result / "topology-validation.json").exists() else {}
    hardware_note = topology.get("ib40", {}).get("hardware_note")
    if hardware_note:
        lines += ["", "## Hardware note", "", str(hardware_note)]
    if failed:
        lines += ["", "## Infrastructure failures", ""]
        for row in manifest.get("conditions", []):
            if row.get("status") == "failed":
                lines.append(f"- `{row.get('run_tag')}`: {row.get('failure_reason', 'unknown failure')}")
    lines += ["", "See `manifest.json` for condition validity, randomized order/seeds, and cleanup "
              "status. A `TEST FAILED` row is an infrastructure failure; an `EXPERIMENT PRODUCED A "
              "BAD RESULT` row is retained as experimental data.", ""]
    (result / "report.md").write_text("\n".join(lines), encoding="utf-8")


def analyze(result: Path, reference_label: str, client_label: str) -> dict[str, int]:
    observations, events = collect_records(result, reference_label, client_label)
    write_csv_gz(result / "raw" / "observations.csv.gz", observations)
    write_csv_gz(result / "raw" / "transport-events.csv.gz", events)
    system_count = 0
    with gzip.open(result / "raw" / "system-observations.jsonl.gz", "wt",
                   encoding="utf-8") as output:
        for run_directory in sorted((result / "logs").glob("rep*-c*")):
            for label in (reference_label, client_label):
                path = run_directory / label / ("reference-system.jsonl" if label == reference_label
                                                 else "client-system.jsonl")
                for row in load_jsonl(path):
                    output.write(json.dumps({"run_tag": run_directory.name,
                                             "host": label, **row},
                                            separators=(",", ":")) + "\n")
                    system_count += 1
    summaries = summarize(result, observations, events)
    write_csv_gz(result / "summaries" / "summary.csv.gz", summaries)
    fields = sorted({key for row in summaries for key in row})
    with (result / "summaries" / "summary.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(summaries)
    make_plots(result, observations, summaries)
    manifest = json.loads((result / "manifest.json").read_text(encoding="utf-8"))
    report(result, summaries, manifest)
    return {"observations": len(observations), "transport_events": len(events),
            "system_observations": system_count, "summary_rows": len(summaries)}
