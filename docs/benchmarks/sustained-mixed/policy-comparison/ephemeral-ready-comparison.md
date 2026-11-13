# Ephemeral ready queue versus the previous policy runs

Measured on 2026-11-13 after all implementation subagents finished. Both policies
received 150 changes/s for 300 seconds: **45,000 acknowledgements, zero drops,
zero final publication debt, verified outputs and idle reopen** in each run.
Compared with the [2026-11-12 runs](README.md), average and p95 publication
latencies fell substantially. This is a comparison of the combined architecture
change, not an isolated measurement of queueing, bulk reads or journal removal.

## Publication latency

Milliseconds; each row has 45,000 exact per-change observations, including drain.

| Policy / architecture | Min | Average | p95 | Max | Drain, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Round robin, previous | 2.23 | 3,255.00 | 7,303.36 | 11,504.35 | 0.321 |
| Round robin, ephemeral ready queue | 16.14 | 110.27 | 207.41 | 369.39 | 0.078 |
| Max latency, previous | 12.14 | 1,329.49 | 2,354.96 | 3,637.94 | 0.365 |
| Max latency, ephemeral ready queue | 13.68 | 98.34 | 187.66 | 300.13 | 0.113 |

Round robin improved average/p95 by **96.6% / 97.2%**; max latency improved them
by **92.6% / 92.0%**. Minimum latency did not improve. Within the new pair,
max latency had 10.8% lower average and 9.5% lower p95 than round robin; its
advantage is much smaller than in the previous pair. These are single runs,
with no repeatability or significance claim.

Each source type has 15,000 observations in each new run:

| Source | Round-robin average / p95 | Max-latency average / p95 |
| --- | ---: | ---: |
| Price | 174.88 / 233.86 | 159.29 / 207.53 |
| Variant | 99.70 / 136.08 | 88.85 / 120.41 |
| Product | 56.22 / 82.44 | 46.88 / 72.21 |

The observation definition is unchanged: offered source change to publication
of its version or later in **all** affected outputs. Source mutation, observation
and fixture publication share the same mutex. Bootstrap is excluded and drain
included. Percentiles use exact nearest rank. Publication remains an ideal
in-memory destination, not a qualified durable external service.

## Coordination cost and remaining work

Counts below exclude bootstrap and include drain. Read requests count point
`get` calls plus requested `multi_get` items, including repeated entities; they
exclude pending-scan rows, which are shown separately. SQLite commits and journal
syncs are separate counters and must not be added as device fsync measurements.

| Metric | Previous RR | New RR | Previous max latency | New max latency |
| --- | ---: | ---: | ---: | ---: |
| Point/bulk entity-read requests | 600,597 | 290,654 | 484,262 | 292,271 |
| Point/bulk backend calls | 600,597 | 237,253 | 484,262 | 238,437 |
| Pending scan calls | 8,028 | 31,576 | 9,901 | 31,266 |
| Pending rows returned | 406,344 | 233,343 | 288,394 | 210,925 |
| SQLite applied writes | 191,111 | 195,000 | 195,000 | 195,000 |
| SQLite write commits | 53,500 | 70,374 | 53,570 | 70,576 |
| Task-journal syncs | 25,051 | 0 | 28,313 | 0 |
| Completed inputs | 101,745 | 105,000 | 105,000 | 105,000 |
| Assigned tasks / result calls | 9,095 | 46,063 | 10,171 | 45,965 |
| Actor synchronous busy time, s | 5.71 | 15.91 | 6.58 | 14.72 |

Point/bulk read requests fell 51.6% for round robin and 39.6% for max latency.
Journal writes/syncs disappeared, but **SQLite commits increased about 32%** and
actor busy time increased. Observed inputs per assigned task fell from about
11.19/10.32 to 2.28/2.28. This is consistent with work being serviced with less
backlog and less opportunity for grouping/coalescing; this experiment does not
isolate the causes. The old round-robin run completed fewer inputs through
coalescing, while both new runs completed 105,000.

Worker acquisition averaged 0.063 ms for round robin and 0.059 ms for max latency,
versus old selection/admission calls averaging 32.12 and 25.09 ms. These are
**different spans**: the new pull omits background preparation. Background refill
still accumulated 293.54/294.25 s across 21,219/21,076 operations. Preparation has
not become free or less frequent. It largely overlaps worker execution, but scan
frequency, smaller result batches and SQLite grouping remain optimization targets.
Actor busy time is synchronous transition elapsed time, not OS CPU utilization;
overlapping operation spans cannot be summed into a wall-time cost model.

Round robin invalidated 33 queued inputs and rejected 168 stale inputs before
insertion; max latency invalidated 19 and rejected 229. Final queues were empty,
unblocked and error-free. These low cancellation counts under this uniform
1,024-chain load do not qualify hot-key behavior. The
[adaptive sizing proposal](../../../ready-queue.md#further-optimization-adaptive-sizing-not-implemented)
remains unimplemented. Next measurements should vary fixed targets with repeated,
alternating-policy runs and directly measure queue-empty duration and batching.

## Matched settings and limits of comparison

Both campaigns used the same Intel N100, Linux 6.18.60 and ext4 filesystem; see
the old [environment](results-150-300/environment.txt) and new
[environment](results-ephemeral-ready-150-300/environment.txt). Both use one
project, 1,024 product chains, identical mixed-source generation, four sequential
task workers, zero injected delay, 32 inputs/1 MiB per task, 16 coordinator
operations, 128 mailbox entries, 64 ingress jobs, and 4,096 generator queue entries.
Refresh stability is zero and logical scheduling time is MAX.

The new campaign additionally uses default ephemeral execution, a fixed queue
of eight waiting tasks with watermark four, selected validation, native SQLite
bulk reads, and unassigned-input invalidation. Its separate control mailbox is
also part of the changed architecture. The old campaign journaled task creation,
completion and settlement with volatile intermediate progress; it did not use
the newly implemented continuation-checkpoint protocol.

A release binary ran the policies sequentially, round robin first, with fresh
backends and completed bootstrap. No builds or tests ran alongside either load
run. Source/executable checksums matched after both runs. Each policy has one
measured run, as in the baseline. Different execution protocols and task sizes
mean these results cannot attribute savings to one feature. They demonstrate
lower latency at the same offered rate, not increased maximum capacity, a
production SLO, equal CPU/energy cost, or global fairness.

## Retained evidence and reproduction

- [Machine-readable comparison](results-ephemeral-ready-150-300/comparison.json),
  generated by [compare-ephemeral.jq](compare-ephemeral.jq).
- Round robin: [summary](results-ephemeral-ready-150-300/round-robin/summary.json),
  [verification](results-ephemeral-ready-150-300/round-robin/verification.json),
  [raw latencies](results-ephemeral-ready-150-300/round-robin/publication-latencies.jsonl.gz),
  [samples](results-ephemeral-ready-150-300/round-robin/samples.jsonl.gz).
- Max latency: [summary](results-ephemeral-ready-150-300/max-latency/summary.json),
  [verification](results-ephemeral-ready-150-300/max-latency/verification.json),
  [raw latencies](results-ephemeral-ready-150-300/max-latency/publication-latencies.jsonl.gz),
  [samples](results-ephemeral-ready-150-300/max-latency/samples.jsonl.gz).
- [Sources](results-ephemeral-ready-150-300/sources.sha256),
  [executable](results-ephemeral-ready-150-300/executable.sha256), and
  [post-run checksum verification](results-ephemeral-ready-150-300/source-verification.txt).

Independent `verify.jq` checks recomputed overall/per-source statistics, matched
summaries and proved ordinals 0–44,999 occur exactly once in each run. Runtime
databases and duplicate stdout were removed after verification; only summaries,
verification, provenance and deterministic gzip raw data are retained here.
Historical measurements were left unchanged. Source hashes identify the measured
tree before the final documentation and helper-naming cleanup.

```sh
nix develop --command cargo build --release --example sustained
nix develop --command bash docs/benchmarks/sustained-mixed/policy-comparison/run.sh /tmp/ripple-policy-new 150 300
nix develop --command bash -c 'gzip -dc docs/benchmarks/sustained-mixed/policy-comparison/results-ephemeral-ready-150-300/round-robin/publication-latencies.jsonl.gz | jq -s --slurpfile summary docs/benchmarks/sustained-mixed/policy-comparison/results-ephemeral-ready-150-300/round-robin/summary.json -f docs/benchmarks/sustained-mixed/policy-comparison/verify.jq'
```
