# Round-robin versus max-latency publication latency

A [2026-11-13 rerun with ephemeral execution and a ready queue](ephemeral-ready-comparison.md)
compares both policies with the historical measurements below. The new runs
retain the same offered workload but change the execution/admission architecture.

Measured on 2026-11-12: **max latency had lower average, p95 and maximum
publication latency in these matched runs**. Each policy received 150 changes/s
for 300 seconds, with 45,000 changes acknowledged, zero drops, and a verified
final output state and idle replay. These are one run per policy, not repeated
trials or a capacity search.

## Overall result

All latency values are milliseconds. Each row contains 45,000 observations.

| Policy | Min | Max | Average | p95 |
| --- | ---: | ---: | ---: | ---: |
| Round robin | 2.23 | 11,504.35 | 3,255.00 | 7,303.36 |
| Max latency | 12.14 | 3,637.94 | 1,329.49 | 2,354.96 |

Max latency reduced average latency by about 59% and p95 by about 68% in these
runs, while both policies completed the same offered load without drops. This
supports preferring max latency for this workload; it does not establish a
universal winner or change the round-robin API default. Its higher minimum is
a reminder that the improvement concerns typical and tail delay, not every
observation. Seconds of publication delay remain even with ideal fixture
workers, so coordination and admission waiting still deserve investigation;
this comparison does not isolate their individual costs. Repeated runs with
alternating policy order, followed by a 200 changes/s comparison, would test
repeatability and the previously failing offered-load point.

## Measurement definition

A latency observation starts when a change is offered to the bounded generator
queue and ends when **all outputs affected by that change have published its
source version or a later version**. It includes generator-queue wait, ingestion,
propagation, scheduling, and fixture publication. Price changes require both
the Price and Product views; Variant and Product changes require the Product
view. Publication is the ideal in-memory fixture's visibility boundary, not a
durable destination write or engine reconciliation acknowledgement.

Every accepted source change gets exactly one observation, including coalesced
changes. Source mutation, output publication and observation completion use the
same mutex, so an output cannot be credited with a change that arrived after its
publication. Bootstrap has no observations. Changes completed during the final
drain are included; there are no unfinished observations hidden from the result.
Dropped offers would be excluded and counted separately; neither run dropped any.

Min/max/average are computed from recorded nanosecond durations. p95 is the exact
nearest-rank percentile (rank 42,750 of 45,000), rather than a histogram upper
bound or a statistic of once-per-second oldest-dirty ages. The prior sustained
report's 32-second oldest-dirty maximum is a different metric and must not be
compared directly with this per-change p95.

## By source type

Each row contains 15,000 observations. Values are milliseconds.

| Policy | Source type | Min | Max | Average | p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| Round robin | Price | 66.34 | 11,504.34 | 3,409.97 | 7,303.77 |
| Round robin | Variant | 3.91 | 11,493.27 | 3,221.71 | 7,298.95 |
| Round robin | Product | 2.23 | 11,504.35 | 3,133.32 | 7,298.94 |
| Max latency | Price | 178.79 | 3,637.94 | 1,654.28 | 2,641.49 |
| Max latency | Variant | 69.03 | 3,152.48 | 1,191.76 | 2,108.09 |
| Max latency | Product | 12.14 | 3,163.85 | 1,142.44 | 2,079.45 |

## Workload and validation

- One process/project, 1024 product chains, equal mixed Price/Variant/Product
  changes; the same generator sequence for both runs.
- Four task workers, sequential input callbacks, zero simulated delay, task cap
  32 inputs/1 MiB; 16 coordinator operations, 128 mailbox entries, 64 ingress
  jobs, and 4096 generator queue entries.
- Refresh stability zero and scheduling logical time MAX, preserving the prior
  sustained experiment's eligibility settings. Policy selection remains scoped
  to the bounded candidate window.
- File-backed SQLite WAL/FULL plus synchronized local journal on ext4; source
  and published view versions remain in RAM. Intel N100, NixOS x86_64 Linux;
  [environment details](results-150-300/environment.txt).
- A release executable ran the policies sequentially, round robin first. No
  builds or tests ran alongside either measured run. Both used fresh backends
  and bootstrapped before their measurement interval. Tail drain was 0.321 s
  for round robin and 0.365 s for max latency.
- Three instrumentation tests cover both publication orders, coalescing,
  changes arriving between publications, bootstrap exclusion, and exact
  percentile calculation. Both policy modes passed a short smoke run before
  the measured runs.
- Independent [jq verification](verify.jq) recomputed overall/per-source
  statistics from raw observations, matched summaries, and verified that every
  ordinal 0–44,999 occurs exactly once. Source checksums remained unchanged
  throughout both runs.

The experiment demonstrates a workload-specific latency difference. It does
not establish repeatability, an overload boundary, a latency SLO, or behavior
with real source/destination services or multiple projects. Instrumentation adds
per-change bookkeeping and retains durations until the run ends; both policies
used identical instrumentation, without an uninstrumented control.

## Artifacts and reproduction

- Round robin: [summary](results-150-300/round-robin/summary.json),
  [compressed raw latencies](results-150-300/round-robin/publication-latencies.jsonl.gz),
  [compressed per-second samples](results-150-300/round-robin/samples.jsonl.gz),
  [independent verification](results-150-300/round-robin/verification.json).
- Max latency: [summary](results-150-300/max-latency/summary.json),
  [compressed raw latencies](results-150-300/max-latency/publication-latencies.jsonl.gz),
  [compressed per-second samples](results-150-300/max-latency/samples.jsonl.gz),
  [independent verification](results-150-300/max-latency/verification.json).
- [Source checksums](results-150-300/sources.sha256),
  [release executable checksum](results-150-300/executable.sha256).

Raw JSONL is retained as deterministic gzip archives. Runtime databases/journals
and duplicate stdout summaries are discarded; summaries and independent
verification records remain. Fresh runs produce uncompressed JSONL and ignored
runtime assets. To verify a saved archive, pipe `gzip -dc` into the verifier:

```sh
nix develop --command bash -c 'gzip -dc docs/benchmarks/sustained-mixed/policy-comparison/results-150-300/round-robin/publication-latencies.jsonl.gz | jq -s --slurpfile summary docs/benchmarks/sustained-mixed/policy-comparison/results-150-300/round-robin/summary.json -f docs/benchmarks/sustained-mixed/policy-comparison/verify.jq'
```

Run from the repository root, using a fresh artifact root:

```sh
nix develop --command cargo build --release --example sustained
nix develop --command bash docs/benchmarks/sustained-mixed/policy-comparison/run.sh /tmp/ripple-policy-new 150 300
nix develop --command jq -s --slurpfile summary /tmp/ripple-policy-new/round-robin/summary.json -f docs/benchmarks/sustained-mixed/policy-comparison/verify.jq /tmp/ripple-policy-new/round-robin/publication-latencies.jsonl
nix develop --command jq -s --slurpfile summary /tmp/ripple-policy-new/max-latency/summary.json -f docs/benchmarks/sustained-mixed/policy-comparison/verify.jq /tmp/ripple-policy-new/max-latency/publication-latencies.jsonl
```

For a single stage, the sustained runner accepts `RIPPLE_LOAD_POLICY=round-robin`
or `max-latency`. `run-stage.sh` accepts that policy as its optional fourth
argument. The saved earlier first-fit experiment artifacts are unchanged.
