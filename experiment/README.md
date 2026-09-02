# OpenNTPD four-transport experiment

Run the complete randomized, three-repetition suite from the repository root:

```sh
./run_experiment.py --config experiment.toml --suite full
```

Run one test/transport combination:

```sh
./run_experiment.py --config experiment.toml \
    --transport ib40 --test directional-load --repeat 3
```

A short transport/trace smoke run is available as `--suite smoke`. The runner
builds isolated binaries below a unique `/tmp/openntpd-experiment-*` directory
on each host. `--install` performs a staged install inside that directory; it
never replaces the host's packaged daemon.

The supplied configuration maps the requested `butterfy` label to the actual
SSH target and hostname `butterfly`. It explicitly names every interface,
address, PCI function, RDMA device, NUMA node, and process CPU. The runner
refuses to begin state-changing tests if any route or hardware property does
not match. On these hosts, PCI device `15b3:1011` identifies the sole active
40 Gb/s InfiniBand pair as MT27600 Connect-IB; that explicit physical mapping
is retained in the inventory instead of silently calling it a different NIC.

Control traffic is kept off the fabric being stressed. `thunder` is used only
as an SSH `ProxyJump`: Ethernet tests are managed through the hosts' IPoIB
addresses, while the InfiniBand tests are managed through their 10 GbE
addresses. The selected management path is recorded for every preflight,
calibration, and measured condition. `thunder` never runs OpenNTPD or load
traffic and is not an experimental endpoint.

The reference daemon is experiment-marked as synchronized to its local clock
and never disciplines or steps `butterfly`. On `rain`, the runner snapshots the
clock, frequency correction, clock services, qdiscs, and processes before any
test. It stops only clock services recorded as active and waits for any
pre-existing `butterfly` slew to finish without cancelling or replacing it.
Between conditions it restores `rain` to a repetition baseline using the saved
frequency and a monotonic-time-projected wall clock. Cleanup cancels only
experiment-created client slews, restores the original service state, records
post-cleanup RDMA resources, and removes the invocation's remote tree. Process
groups are tracked with Linux `/proc` start ticks to prevent cleanup from
signaling a reused PID.

Repetition baselines use the median of the lowest-uncertainty SSH-midpoint
measurements, require a second confirming measurement, and retry bounded clock
placement corrections. A failed/interrupted invocation can be continued with
`--resume RESULTS_DIRECTORY` only when cleanup was certified on both hosts and
the retained condition prefix ends exactly at a repetition boundary. Resume
checkpoints preserve the prior manifest/report, source hashes, cleanup record,
and run order in the same self-contained result directory.

Before any clock service is stopped, the runner performs a short no-discipline
open/exchange/restart/exchange preflight on every selected backend. Kernel UDP
reopens its sockets. Verbs transports reset their existing QPs, drain
completions, replenish receives, rebuild raw-packet steering where applicable,
and retain the device resources opened before the NTP engine chroot. A failed
preflight aborts before the long measurement matrix.

The 10 GbE contention conditions use independent kernel-UDP `iperf3` streams.
The ConnectX-5 conditions use multiple rate-limited UD/RoCE streams because the
installed `iperf3` 3.9 process cannot approach that link's sustainable rate;
the InfiniBand conditions use the same grouped perftest mechanism with native
UD. The launcher starts every stream concurrently, pins each one explicitly,
and requires a valid completion/rate record from every child. Before stopping
either host's clock service, the runner performs bandwidth and PPS saturation
probes on every selected physical path. Their measured sustainable rates—not
nominal link speed—define the 25%, 50%, and 90% controls used by the measured
conditions. The probes, rate-control mapping, requested rates, and achieved
Gbit/s/Mpps remain in the manifest and logs. Requested load is never
substituted for achieved load in the summaries.

Short burst groups may finish before the orchestrator's status round trip.
That is accepted only when every supervised child reports exit status zero;
the condition is still rejected unless every per-stream traffic log contains
a valid achieved-rate record. A connected kernel UDP client can also receive
ICMP port-unreachable while the server is deliberately stopped. That event is
retained as `peer_unreachable` and is expected only in the injected
server-restart condition; it remains fatal in every other context.

Every condition is classified independently:

- `TEST FAILED`: infrastructure or test validity failure such as SSH loss,
  topology mismatch, process crash, CQ failure, or failed cleanup.
- `EXPERIMENT PRODUCED A BAD RESULT`: the machinery ran, but synchronization
  was poor or all samples were rejected. Those observations remain data.
- `VALID DATA`: at least one accepted sample was recorded in the observation
  window.

See [schema.md](schema.md) for raw fields and result layout.
