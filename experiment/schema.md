# Result and raw-data schema

Each invocation creates:

```text
results/<timestamp-id>/
  manifest.json
  config.toml
  run-order.json
  butterfy-system.json
  rain-system.json
  topology-validation.json
  raw/
    observations.csv.gz
    transport-events.csv.gz
    system-observations.jsonl.gz
    butterfy-agent-state.json
    rain-agent-state.json
    conditions/*.json
    configs/*/*.conf
    load-specs/*/*.json
  logs/
    calibration-*/
  summaries/summary.csv
  summaries/summary.csv.gz
  plots/*.svg
  report.md
```

`observations.csv.gz` has one row for every received, rejected, timed-out, or
send-failed OpenNTPD query. Important columns are:

- experiment identity: `experiment_id`, `repetition`, `transport`, `test`,
  `condition`, `run_tag`, `sequence`, and `query_token`;
- observation clocks: `observation_time_unix_ns` and
  `observation_monotonic_ns`;
- T1/T4: protocol values plus exact client-side `*_unix_ns` values;
- T2/T3: protocol values, exact 32.32 hexadecimal wire fields, and the joined
  server-side integer timestamps where available;
- computed values: `rtt_seconds`, `rtt_ns_exact`, `clock_offset_seconds`,
  `clock_offset_twice_ns_exact`, and both wire-derived and exact server
  processing time. The analyzer replaces floating-point estimates with values
  recomputed from joined integer-nanosecond T1--T4 fields whenever all four
  timestamps exist; twice-offset remains an integer so half-nanosecond results
  are lossless;
- disposition/state: `accepted`, `reject_reason`, filtered offset, peer jitter,
  dispersion, frequency correction, trust level, filter occupancy, peer state,
  stratum, and daemon synchronization state.

The opaque standard NTP transmit timestamp is used as the join token. The
packet remains an ordinary NTP packet; no experimental extension changes its
wire semantics.

`transport-events.csv.gz` contains socket errors, malformed packets, injected
drops, send-ring overruns, CQ/completion failures, receive-repost failures, and
QP recovery events. These are intentionally separate from NTP sample
rejection.

`system-observations.jsonl.gz` records software clock state, CPU/load state,
memory/vm counters, per-interface counters, and actual process affinity. The
sampler follows daemon restarts through the host state journal. The two
`*-agent-state.json` files retain every tracked command, PID/start tick, and
cleanup event after the compact cleanup status is written to `manifest.json`.

`manifest.json.network_load_calibration` records the observed bidirectional
saturation rate for each selected transport and traffic mode. Condition
metadata and summary rows retain both `requested_background_*` and
`achieved_background_*` rates. Calibration happens while the hosts' original
clock services are still active, before OpenNTPD measurement state is
established.

Summary residuals come from fitting `offset(t) = a + b*t` within each
condition. They are offset-estimator residuals between the two machines, not
absolute UTC accuracy.
