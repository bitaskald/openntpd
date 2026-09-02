# OpenNTPD four-transport experiment

Experiment ID: `20260902T010900Z-cd88ff`

Conditions with valid data: 372; test failures: 0; bad experimental results: 0.

This experiment has no external timing reference. Each offset-estimator residual is one measured relative clock offset minus the value predicted at that time by the fitted free-running drift line. It measures scatter around that trend, not absolute UTC accuracy.

All T1–T4 values use software `CLOCK_REALTIME` timestamps placed at equivalent transport submission/receive boundaries. Hardware timestamps are not used. `rain` is placed near `butterfly` once per repetition before measured conditions; that SSH midpoint placement is metadata, not an NTP observation.

Host restoration status: **complete**.

## Artifacts

- `raw/observations.csv.gz`: per-exchange T1–T4 records and OpenNTPD state.
- `raw/transport-events.csv.gz`: socket, CQ, ring, drop, and recovery events.
- `summaries/summary.csv`: one row per repetition × transport × test × condition.
- `plots/`: common-axis SVG comparisons.
- `logs/`: complete daemon, load-generator, system-sampler, and orchestration logs.

## Free-running measurement noise

Median across complete repetitions after fitting and subtracting `offset(t) = a + b*t` within each condition:

| transport | min RTT µs | median RTT µs | p95 | p99 | p99.9 | RMS residual µs | p99.9 abs residual µs | fitted frequency ppm |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| udp10 | 276.961 | 388.625 | 413.570 | 418.622 | 419.400 | 14.579 | 41.820 | 36.998 |
| udp100 | 265.597 | 369.132 | 383.367 | 391.979 | 393.917 | 11.526 | 29.658 | 37.446 |
| uudp100 | 157.597 | 202.866 | 254.806 | 261.900 | 263.496 | 13.923 | 28.556 | 35.478 |
| ib40 | 161.540 | 253.467 | 266.406 | 276.843 | 279.191 | 11.078 | 39.397 | 38.086 |

## Steady-state synchronization

| transport | measured offset µs | filtered offset µs | frequency ppm | jitter µs | dispersion µs | rejected rate | sync losses |
|---|---:|---:|---:|---:|---:|---:|---:|
| udp10 | 231.531 | 260.353 | 0.000 | 183.353 | 0.000 | 0.000000 | 0 |
| udp100 | 5.884 | -43.392 | 0.000 | 429.682 | 0.000 | 0.000000 | 0 |
| uudp100 | -1435.745 | -2478.361 | 0.000 | 1985.635 | 0.000 | 0.000000 | 0 |
| ib40 | 77.000 | 85.592 | 0.000 | 205.623 | 0.000 | 0.000000 | 0 |

## Recovery

Clock convergence means three consecutive accepted samples within 1 ms of zero; frequency convergence means three samples within 1 ppm of the saved baseline. Overshoot and sign reversals are maxima across repetitions; sign reversals ignore samples inside a ±1 ms deadband.

| transport | clock condition | median convergence s | maximum overshoot µs | maximum sign reversals |
|---|---|---:|---:|---:|
| udp10 | modest-slew | n/a | 0.000 | 0 |
| udp10 | large-startup-step | 4.245 | 1568.760 | 1 |
| udp100 | modest-slew | n/a | 0.000 | 0 |
| udp100 | large-startup-step | 4.257 | 2360.136 | 1 |
| uudp100 | modest-slew | n/a | 0.000 | 0 |
| uudp100 | large-startup-step | 4.303 | 1631.934 | 1 |
| ib40 | modest-slew | n/a | 0.000 | 0 |
| ib40 | large-startup-step | 4.290 | 1633.305 | 1 |

## Network-load calibration

Saturation probes ran before clock-service changes. Their measured rates defined the subsequent 25%, 50%, and 90% controls.

| transport | mode | calibrated Gbit/s | calibrated Mpps |
|---|---|---:|---:|
| udp10 | bandwidth | 7.276 | 0.650 |
| udp10 | pps | 0.336 | 0.656 |
| udp100 | bandwidth | 88.840 | 10.845 |
| udp100 | pps | 8.260 | 16.149 |
| uudp100 | bandwidth | 83.830 | 10.234 |
| uudp100 | pps | 8.060 | 15.735 |
| ib40 | bandwidth | 39.950 | 2.439 |
| ib40 | pps | 8.680 | 16.917 |

## Achieved background load

| transport | maximum Gbit/s | maximum Mpps |
|---|---:|---:|
| udp10 | 6.492 | 0.588 |
| udp100 | 80.520 | 14.080 |
| uudp100 | 81.900 | 15.633 |
| ib40 | 40.930 | 16.127 |

## Hardware note

The installed PCI 15b3:1011 adapter identifies as MT27600 Connect-IB; the config explicitly maps the requested ConnectX-3-labelled ib40 path to this sole active 40Gb InfiniBand pair.

See `manifest.json` for condition validity, randomized order/seeds, and cleanup status. A `TEST FAILED` row is an infrastructure failure; an `EXPERIMENT PRODUCED A BAD RESULT` row is retained as experimental data.
