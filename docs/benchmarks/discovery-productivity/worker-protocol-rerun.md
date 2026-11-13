# Load rerun with worker assignment/receipt protocol

Executed 2026-11-13 after the [worker-boundary correction](../../worker-protocol.md).
Workers use assignments, explicit continuation/completion responses and bounded
submission receipts. Diagnostic snapshots do not drive worker decisions.

The release executable was rebuilt through the pinned Nix shell. Five serial
processes used fresh file backends, separated SQLite lanes, independent native
read/write combiners and WAL/FULL. Conditions: 150 changes/s, 1024 chains,
interleaved sequence/seed17, max-latency policy, ephemeral execution, four
sequential workers, no injected delay, task cap32/1MiB, ready target8/watermark4,
10ms sparse retry, actor16/mailbox128/ingress64, generator4096, zero stability,
logical time MAX. Detailed SQLite timing was on throughout. No builds, tests or
other experiment processes overlapped measurements. The existing full correctness
suite, eight worker-protocol tests, both example suites, formatting and strict
Clippy had passed for this implementation before these runs.

## Instrumentation screens

Four 60-second runs, ordered off/on/on/off. Each independently verified all
9000 changes and 21000 completed inputs, final outputs/coverage and idle reopen.

| Pair/order | Observations | Arrival CPU s | p95 ms | Maximum ms |
| --- | --- | ---: | ---: | ---: |
| 1, first | Off | 37.81 | 45.662 | 96.182 |
| 1, second | On | 39.08 | 47.100 | 122.438 |
| 2, first | On | 39.21 | 46.811 | 82.949 |
| 2, second | Off | 37.92 | 45.652 | 88.274 |

On/off arrival CPU effects were +3.36% and +3.40%; p95 effects were +3.15% and
+2.54%. Neither crossed the predeclared 5% investigation threshold. Two short
pairs do not statistically establish negligible overhead. All raw latency,
ordinal, trace and diagnostic accounting checks passed before the sustained run.

## Five-minute instrumented result

All 45000 changes (15000 per source type) acknowledged, zero drops; 105000 inputs
completed and 93637 tasks assigned including drain. Final versions/outputs,
coverage and idle reopen passed. Across screens and sustained run, 81000 changes
and 189000 completed inputs verified.

| Source | Mean ms | p50 ms | p95 ms | p99 ms | Maximum ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| All | 25.208 | 22.161 | 46.465 | 60.136 | 104.410 |
| Price | 40.040 | 37.296 | 55.447 | 71.000 | 104.410 |
| Variant | 23.907 | 21.977 | 36.051 | 45.665 | 73.472 |
| Product | 11.676 | 11.525 | 20.022 | 26.644 | 43.917 |

Latencies are exact original-offer to all affected outputs published, including
drain. Arrival CPU was **196.25 s**, **4.361 ms per acknowledged change**, and
1.869 ms per completed arrival-interval input (104994 inputs). Whole-process CPU
was 157.40 user + 41.29 system = **198.69 s**, with 302.05 s elapsed and peak RSS
35080 KiB. Phase counter differences identify 2.36 CPU s before arrivals, 0.08 s
in drain and less than one 10ms tick in reopen; whole-process costs also include
export/exit. These elapsed and CPU measurements are distinct.

Drain took 20.4ms. One-second samples peaked at nine missing versions, 77.4ms
oldest dirty age, four unacknowledged ingress changes and two blocked ready tasks.
The post-warmup endpoint publication-debt slope was -0.0044 versions/s, with
150.001 acknowledgements/s. No sustained endpoint debt growth was observed;
sampled peaks are not continuous bounds, and one run does not qualify capacity.

## Findings

During arrivals, 177522 completed refills split into 61307 productive (34.535%),
116206 filtered (65.460%) and nine empty (0.005%). Admission made 333800 scans:
61307 productive, 116206 filtered and 156287 empty. Native scan snapshots counted
333801 calls; sequential boundary snapshots/in-flight work cause small differences.
Returned pending rows numbered 844339. Of 938577 discovered work slots, 833441
(about 88.8%) were occupied, none ineligible and 105136 provisional candidates.
Of 7296 sampled repeated same-demand visits, 7295 were still occupied. No visit
history evictions occurred. Repeated work remains a lead; pending wakes already
coalesce and cursor progress/in-flight wakes still prevent assuming safe removal.

Arrival native point/bulk reads: 261049 calls / 292613 returned items. There were
79471 write-containing commits and 194993 applied record writes. Owner busy elapsed
was 24.125s; overlapping operation elapsed was 1365.756s, which is not CPU time.
No commit reached 50ms and no publication reached 200ms. The 21886 retained
instrumented events had zero drops. Historical storage/publication outliers were
not reproduced, so H4 still lacks a linked tail explanation; H6's safely avoidable
CPU component remains unresolved. Scheduling/storage defaults stay unchanged.

The earlier [snapshot-driven harness report](report.md) recorded arrival CPU
196.15s and p95/max 46.164/115.383ms. The corrected run is descriptively close,
but these are different driver implementations and unpaired runs. This is not
an isolated speedup/regression estimate or evidence that the removed snapshot
calls had no cost. A repeated matched comparison is required for an effect claim.
This rerun establishes a fresh descriptive point with the corrected boundary.

## Verification and retention

The runner (historical artifact removed) captured exact source/executable hashes, options, host/process
information, order, working diff, actual offers and deterministic trace. Source
hashes matched at each stage's end. Independent raw checks verified ordinal
coverage, source labels, offer multiset, p50/p95/p99/min/mean/max, outputs and
refill/filter/installation accounting. Raw events were reviewed using
analysis (historical artifact removed) and tail review (historical artifact removed). No run failed or was excluded.
Raw evidence was created only in fresh `/tmp/ripple-worker-load-screens-20261113`
and `/tmp/ripple-worker-load-observe-20261113`, verified before cleanup. This report
and engine implementation/regression tests remain; one-off scripts were removed; no new capacity or global latency guarantee is claimed.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
