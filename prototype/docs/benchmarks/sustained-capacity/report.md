# Five-minute throughput discovery with discovery cache off and on

**A single repeatable maximum could not be established in this campaign.** Early
five-minute trials passed at **1500 changes/s with cache off** and **1400/s with
cache on**, but the cache-off 1500/s repeat failed badly. Later, both settings
failed even at 700/s during large I/O stalls. Treat the early results as individual
passing observations, not reliable operating limits or a causal cache comparison.
The final matched 300/s pair also diverged: cache off failed during stalls,
while cache on passed with a 325.81ms maximum. This supplies one lower-rate
cache-on observation, not a repeatable maximum for either configuration.

Executed 2026-11-14 on revision
`1ae5230bc806416dce29e563108b804f6eae5777`. No engine or load-driver changes were
made. The release `sustained` example was built once, before measurements, using
the repository's Nix development shell. Trials ran serially with fresh backends;
no builds or correctness suites ran alongside arrival intervals.

## Discovery results

The initial 60s screens doubled rates until overload, then narrowed the boundary:

| Cache | Rate changes/s | Publication p95 ms | Maximum ms | Dropped offers | Drain s | Observation |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Off | 300 | 117.81 | 168.78 | 0 | 0.047 | Bounded short screen |
| On | 600 | 116.89 | 185.21 | 0 | 0.062 | Bounded short screen |
| Off | 600 | 131.37 | 209.77 | 0 | 0.067 | Bounded short screen |
| Off | 1200 | 270.21 | 486.78 | 0 | 0.089 | Bounded short screen |
| On | 1200 | 328.67 | 533.24 | 0 | 0.076 | Bounded short screen |
| On | 2400 | 6008.33 | 6821.18 | 52983 | 3.588 | Overload |
| Off | 2400 | 5917.70 | 8483.54 | 47441 | 3.380 | Overload |
| Off | 1800 | 5762.13 | 8583.91 | 10717 | 3.398 | Overload |
| On | 1800 | 5812.71 | 6368.43 | 17051 | 3.562 | Overload |
| On | 1500 | 4057.29 | 5018.66 | 0 | 2.483 | Growing ingress queue; fails screen |
| Off | 1500 | 2888.17 | 4687.03 | 0 | 0.625 | Candidate for long trial |

Five-minute trials, in execution order:

| Cache | Rate changes/s | Verified accepted changes | Dropped offers | p95 ms | Maximum ms | Drain s | Qualification |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Off | 1500, first | 450000 | 0 | 2997.85 | 5486.23 | 0.670 | Pass in this trial |
| On | 1400 | 420000 | 0 | 2844.01 | 3664.35 | 0.754 | Pass in this trial |
| Off | 1600 | 468923 | 11077 | 5752.15 | 9319.15 | 3.375 | Fail |
| On | 1500 | 422828 | 27172 | 6187.53 | 11475.67 | 6.251 | Fail |
| Off | 1500, repeat | 284113 | 165887 | 10415.57 | 15078.87 | 6.148 | Fail; first pass not reproduced |
| On | 700 | 202908 | 7092 | 6154.64 | 21314.00 | 0.202 | Fail despite recovered final queue |
| Off | 700 | 199141 | 10859 | 6121.90 | 28608.77 | 0.289 | Fail despite recovered final queue |
| Off | 300 | 89982 | 18 | 9274.91 | 19424.25 | 0.117 | Fail; late maximum grew 2.84× |
| On | 300 | 90000 | 0 | 247.54 | 325.81 | 0.187 | Pass in final trial |

Between the 1500/s repeat and the 700/s long trials, further 60s screens failed:
cache off at 1200/s dropped 3634 offers, peaked at 14019.47ms and drained in 6.324s;
cache on at 800/s dropped none but peaked at 6069.20ms and drained in 1.226s.
The latter's 30s-window maximum increased from 4658.52 to 6069.20ms.

The first passing off 1500/s trial had 60–180s versus 180–300s maximum publication
latencies of 5145.84/5263.38ms (ratio 1.023), p95 of 3006.40/3005.41ms, mean ingress
backlog 76.79/79.42, and mean missing-version debt 2650.61/2706.14. The on 1400/s
trial had maximum 3664.35/3617.37ms (ratio 0.987), p95 of 2852.30/2866.57ms,
backlog 70.90/69.53, and debt 2617.75/2645.26. These were bounded but multi-second
latency regimes, not low-latency recommendations.

In the final on 300/s trial, the early/late maxima were 324.48/325.81ms,
p95 was 246.85/251.64ms, mean ingress backlog was 6.34/6.75 changes, and mean
missing-version debt was 44.33/50.64. All ten 30s maxima fell between 295.12
and 325.81ms. The matching off trial had mostly sub-400ms window maxima but
large excursions to 6.85, 19.42 and 12.22s; its late p95 grew 7.92 times.
The matched workload trace was identical, but time-varying storage conditions
prevent attributing the difference to caching.

## Why the initial boundary is not a reliable maximum

Initially the observed brackets were 1500–1600/s off and 1400–1500/s on, at 100/s
search resolution. The subsequent repetition invalidated promoting those to
repeatable capacity claims. In the off 1500/s repeat, accepted throughput fell
from 1500/s to an eventual 284113 accepted offers over 300s, and about 4140 changes
remained queued during overload. This is a failed offered-rate trial, not a
sustainable 947/s measurement.

Native SQLite mean batch-commit elapsed time increased from 4.056ms in the first
off 1500/s trial to 7.222ms in its repeat. Native CAS-batch mean elapsed time rose
from 4.285 to 7.637ms. Point-read lane operation means changed much less,
0.0352→0.0391ms. These spans include their documented waits; they do not isolate
device service time or prove an SSD cause.

A host spot check found a FORESEE 512GB nonrotational SATA device with write-back
caching, ample free filesystem space, and no other CPU-heavy user process. During
the on 700/s trial, `/proc/pressure/io` reported 60s averages of 22.37% some-stall
and 17.50% full-stall time. This includes the benchmark's own I/O. The on 700/s
30s-window maxima were 0.70, 0.76, 1.14, 20.72, 21.31, 1.13, 1.09, 1.14, 0.88, 0.97s;
off 700/s peaked at 28.61s in the 120–150s window before recovering. A short final
drain or a stable late window would hide those failures.

The source and executable stayed unchanged. The storage-path slowdown is an
observed correlate; its root cause was not established. No cache capacity gain
or regression can be inferred from these time-separated boundaries. A reliable
maximum requires repeatable host/storage conditions and repeated passing/failing
brackets; this campaign did not achieve that qualification.
After the first repetition failed, the search therefore switched from a nominal
100/s boundary refinement to later screens and lower-rate qualification trials.
The planned repeated passing bracket was not achieved. No completed trial was
discarded because it contradicted an earlier result.

## Workload and meaning of stability

The workload matches the [storage-cache comparison](../storage-cache/report.md):
1024 product chains, interleaved changes across Price/Variant/Product, seed17,
max-latency scheduling, four sequential workers, zero callback delay, task
cap 32/1MiB, ready target 8/watermark 4, coordinator 16/mailbox 128/ingress 64,
generator 4096, ephemeral execution, native reads, and separated SQLite WAL/FULL
lanes. Source and publication are ideal in-memory version mocks. Observations
stride 128 and detailed storage timings were enabled for every trial. Cache on
uses the default opt-in discovery profile: 1024 records/8MiB and 100ms population
interval. Cache off installs no cache wrapper. Logical time is MAX and stability
periods are zero.

Host: Intel N100, four cores, Linux 6.18.60, local ext4 `/dev/sda2`. Source events
are open-loop offers, not completed task inputs. The bounded ingress queue drops
excess offers explicitly. Publication latency runs from the actual original
offer until **all affected outputs** include that change; it includes generator
queueing and tail drain. Coalesced changes each retain an observation.

The qualification rules were recorded before the first five-minute trial:

- Every offer must be accepted, with no drops. All accepted changes must pass
  the final source/output convergence, coverage and idle-reopen checks.
- Compute exact nearest-rank publication statistics in 30-second offer-time
  windows. Include offers from the final timer tick in the last window.
- Exclude the first 60s from drift comparisons. Compare 60–180s with 180–300s:
  late maximum and p95 must each be at most 1.25 times their early values.
- Mean sampled ingress backlog and missing-version debt may grow by at most
  the larger of 25% of the early mean or 100 changes/version steps. Reject
  sustained queue saturation. Final drain must take less than one second.
- Repeat the final passing rate on a fresh backend. Refine the capacity bracket
  to 100 source changes/s; do not claim an exact mathematical maximum.

The 25% tolerance accommodates stochastic tails. It is an empirical drift screen,
not a statistical proof of stationarity, a fairness guarantee, or a latency SLO.
No absolute latency target was supplied: bounded multi-second latency can pass.
The experiment measures this workload and host, not universal engine capacity.

The harness verifies final outputs and idle replay. Additional analysis checks
unique publication ordinals, accepted/dropped/offer accounting, original offer
timestamps and `published_ns - offered_ns == nanos` independently from summaries.
Overload trials can pass correctness for accepted changes while failing capacity.
Raw publication source labels and exact p95/maximum/count are also checked against
the trace definition and reported summaries. All 22 trials, including nine
five-minute trials, finished the built-in convergence and reopen oracles.
Across the campaign, 3888000 changes were offered, 3534069 accepted changes
were verified, and 353931 offers were dropped in disqualified trials. Final raw
checks passed for every trial; no observation events were dropped and no visit
histories were evicted. Source and executable hash checks passed. The release
build and documentation whitespace check passed; no production code changed.

## Reproduction and artifacts

Build once before timing, then use a fresh directory for every trial:

```sh
nix develop --command cargo build --release --example sustained
nix develop --command env RIPPLE_LOAD_CACHE=0 RIPPLE_LOAD_DIR=/tmp/ripple-off-1500-fresh RIPPLE_LOAD_RATE=1500 RIPPLE_LOAD_SECONDS=300 RIPPLE_LOAD_PRODUCTS=1024 RIPPLE_LOAD_POLICY=max-latency RIPPLE_LOAD_SEED=17 RIPPLE_LOAD_SEQUENCE=interleaved RIPPLE_LOAD_ADMISSION=ready RIPPLE_LOAD_EXECUTION=ephemeral RIPPLE_LOAD_READS=native RIPPLE_LOAD_OPERATIONS=16 RIPPLE_LOAD_INGRESS=64 RIPPLE_LOAD_OBSERVATIONS=1 RIPPLE_LOAD_OBSERVATION_STRIDE=128 RIPPLE_LOAD_STORAGE_TIMINGS=1 target/release/examples/sustained
```

Set `RIPPLE_LOAD_CACHE=1`, choose the desired rate, and change the directory for
cache-on trials. Each trial exports `summary.json`, `samples.jsonl`,
`actual-offers.jsonl`, `publication-latencies.jsonl`, `workload-trace.jsonl` and
sampled observation events. Temporary campaign artifacts, analysis scripts,
qualification rules, source/executable hashes and process measurements are in
`/tmp/ripple-capacity-20261114/`; they are local evidence, not committed fixtures.
The matched executable SHA256 is
`db607dc2ae7e06a31c1daede49377e8cc8876d31dc5f1922bd5887c3c4df3734`.
