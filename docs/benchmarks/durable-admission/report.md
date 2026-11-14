# Durable admission markers versus repeated discovery

Durable markers reduced arrival CPU **17.70% and 18.09%** across two matched
pairs, but increased overall publication p95 **54.06% and 54.08%**, mean
**57.90% and 57.92%**, and applied record writes **46.16%**. All 226500 changes
verified with zero drops across five five-minute trials and a 10-second smoke.
The provisional implementation was **discarded**; the current design remains.
This is a latency-preserving decision in the absence of an agreed latency budget,
not a finding that durable admission cannot save CPU.

Executed 2026-11-13 from source revision `cadc084e2ecdf3d7505a3712b0a9e0c9a92ead11`
plus the isolated experimental implementation described below. This executed the
former `test-plan.md`, removed after completion; the production contracts in
`docs/` remain authoritative.

## Experiment and interpretation boundaries

All measured trials use 150 offered changes/s for 300 seconds, 1024 chains,
equal Price/Variant/Product counts, interleaved sequence/seed17, max-latency,
ephemeral execution, four sequential workers and no injected callback delay.
Task cap32/1MiB, ready target8/watermark4, sparse retry10ms,
actor16/mailbox128/ingress64, generator4096, native reads, zero stability and
logical time MAX are unchanged. SQLite retains separated scan/read/write lanes,
independent read/write combiners and WAL/FULL durability. Observations use stride128
and detailed storage timing throughout.

The release executable is built before measurement through `nix develop --command`.
Each trial runs serially in that shell against a fresh backend; no build, test or
other load process overlaps a measurement interval. A fresh original-system
baseline precedes implementation. A second baseline uses the same experimental
executable with markers disabled so the primary comparison shares executable and
instrumentation. Trace CRC32 is `7ab53949`; actual offer times remain runtime times,
not substituted planned times. Matching traces therefore mean identical ordered
offered source/entity changes, with ordinary runtime emission jitter.

Arrival counters subtract post-bootstrap snapshots. Publication latencies cover
all offers through drain. Whole-process CPU/RSS use GNU time; arrival and phase
user/system CPU use `/proc` at 100 ticks/s. Tick quantization and sequential
boundary snapshots can put a few in-flight operations on different sides of a
boundary. Refills are attributed at completion. Refill elapsed spans include
asynchronous waits and overlap the rest of the pipeline; contained scan spans
must not be added to refill time or interpreted as CPU savings.
CPU/change divides by the 45000 measured offers. Arrival CPU/input uses inputs
completed by the arrival-stop snapshot; whole-process CPU/input uses the 105000
measured inputs completed through drain. Bootstrap CPU remains in whole-process
cost and is identified separately; bootstrap inputs are excluded from these
normalization denominators. Native point/bulk read items count requested keys.

## Provisional marker implementation

The opt-in constructor adds `admission_markers[work_slot] = input_id` to the
source record, scoped by its enclosing non-repeating record lifetime. Resolver
slots use rule ID; refresh slots use subscription ID. Record CAS preserves the
map during concurrent ingestion and propagated demand. No demand is cleared to
suppress discovery. Empty maps are omitted from serialization.

After selection/authoritative validation and before queue installation, bounded
native bulk reads plus grouped record CAS acquire markers for matching frozen
snapshots. Changed snapshots and conflicting admissions are disposable preparation.
This implementation pays an additional authoritative read before marker CAS;
it is an implementation measurement, not a lower bound on durable admission cost.
Prepared and executing inputs retain their markers. Resolver nonfinal pages keep
the same marker. Final source reconciliation removes only the matching input's
marker in the same conditional write as coverage/revision reconciliation, so newer
demand remains pending.

SQLite reuses its existing `pending` column and partial key index as an
unassigned-demand projection. Fully occupied records leave the index and are
excluded in SQL before their payloads are read. If another slot is available,
the record remains indexed; the storage discovery hint omits marked slot bounds,
while authoritative reads retain all demand. No table, index or schema migration
is added. Index entry maintenance and larger payload serialization are contained
in measured record writes, commits and CPU. Examined-slot counters describe the
returned discovery hints, not hidden SQL index internals.

Invalidated preparation and stale installation results queue identity-guarded
marker release CAS operations without clearing demand. Cleanup uses existing
bounded actor I/O slots, and refill waits for that cleanup before preparing
replacement work. Clean queued work can still be assigned. Release writes and
commit costs are included; release-containing writes usually also settle source
responsibility and must not be added to the total applied-write count.

The variant does not implement crash recovery, abandoned-assignment repair,
leases or production ownership. Normal-operation marker balance and a final full
scan prove clean completion for these trials. They do not qualify reopening an
interrupted variant. An optional idle reopen after clean convergence is merely
a harness check and is not an acceptance gate for marker recovery.

## Fresh baseline and matched trial order

The fresh original-system baseline completed all 45000 changes and 105000
inputs. Arrival CPU was 154.70 user + 41.00 system = 195.70s; whole-process CPU
was 156.51 user + 41.58 system = 198.09s. Overall mean/p50/p95/p99/maximum
publication latency was 25.043/22.124/45.928/57.988/97.487ms. Arrival applied
writes/write-containing commits were 194992/79421. This fresh result precedes
implementation; the detailed tables below use the matched executable instead.

| Pair | First trial | Second trial | Changes per trial | Final inputs per trial |
| --- | --- | --- | ---: | ---: |
| 1 | Baseline, markers off | Markers on | 45000 | 105000 |
| 2 | Markers on | Baseline, markers off | 45000 | 105000 |

All trials acknowledged every offer, with 15000 changes per source type,
zero drops, exact ordinal coverage, final output/source-version convergence and
no remaining pending demand. Both marker trials also balanced every admitted
marker with a release through drain and passed a full-record marker/demand audit.
No observation events were dropped and no visit-history entries were evicted.
One-second sampled peaks below are not continuous bounds. Queue count targets
remain eight in both modes; sampled occupancy can be lower.

Original release SHA256:
`3d32653dbee921e36657cacca75cc51235775bdae7c1231ae4e686a93c20cc36`.
Shared matched release SHA256:
`85cf5da73d8cf4f57be2a2084aba0b8a19448f46ba36b1aa9803f793a514698b`.
Source/executable checks matched at each measured trial's end. The fresh original
and matched baseline CPU differ 1.17%; this is descriptive variation across
source/instrumentation and time, not an isolated overhead estimate.
All five long-run trace files also have the same SHA256:
`878e4b4b91d481c09860057298a52b4f9c7fc265f4330d276b058c517c0ac513`.

## Pair 1: baseline followed by markers

Positive differences mean markers minus baseline. Marker release writes overlap
the ordinary source-settlement writes; they are not all additional writes.
Commit attempts come from the native timed batch-commit call counter;
write-containing commits count known durable CAS commits, not filesystem fsyncs.
New counters with a zero baseline have no percentage effect.

| Measurement | Baseline | Markers | Difference | Effect |
| --- | ---: | ---: | ---: | ---: |
| Arrival user CPU s | 157.21 | 125.67 | -31.54 | -20.06% |
| Arrival system CPU s | 40.77 | 37.26 | -3.51 | -8.61% |
| Arrival total CPU s | 197.98 | 162.93 | -35.05 | -17.70% |
| Arrival CPU ms/change | 4.400 | 3.621 | -0.779 | -17.70% |
| Arrival CPU ms/completed input | 1.886 | 1.552 | -0.334 | -17.70% |
| Whole-process user CPU s | 159.02 | 127.68 | -31.34 | -19.71% |
| Whole-process system CPU s | 41.37 | 37.94 | -3.43 | -8.29% |
| Whole-process total CPU s | 200.39 | 165.62 | -34.77 | -17.35% |
| Whole-process CPU ms/change | 4.453 | 3.680 | -0.773 | -17.35% |
| Whole-process CPU ms/completed input | 1.908 | 1.577 | -0.331 | -17.35% |
| Bootstrap CPU s | 2.34 | 2.59 | +0.25 | +10.68% |
| Drain CPU s | 0.07 | 0.08 | +0.01 | +14.29% |
| Reopen/export-check CPU s | 0.00 | 0.01 | +0.01 | — |
| Arrival completed inputs | 104994 | 104991 | -3 | -0.00% |
| Final completed inputs | 105000 | 105000 | +0 | +0.00% |
| Applied record writes (arrival) | 194996 | 284997 | +90001 | +46.16% |
| Commit attempts (arrival) | 81406 | 74009 | -7397 | -9.09% |
| Commits containing writes (arrival) | 79442 | 73459 | -5983 | -7.53% |
| Applied writes including drain | 195000 | 285016 | +90016 | +46.16% |
| Write commits including drain | 79445 | 73469 | -5976 | -7.52% |
| Commit elapsed s (contains waits; not CPU) | 280.812 | 265.662 | -15.150 | -5.40% |
| Admission marker write attempts | 0 | 90004 | +90004 | — |
| Applied admission marker writes | 0 | 90002 | +90002 | — |
| Admitted marker slots | 0 | 105001 | +105001 | — |
| Release marker write attempts | 0 | 109835 | +109835 | — |
| Applied release-containing writes | 0 | 104999 | +104999 | — |
| Released marker slots | 0 | 104999 | +104999 | — |
| Productive refills | 61383 | 36117 | -25266 | -41.16% |
| Filtered refills | 116411 | 3 | -116408 | -100.00% |
| Empty refills | 7 | 725 | +718 | +10257.14% |
| Productive scans | 61383 | 36117 | -25266 | -41.16% |
| Filtered scans | 116411 | 3 | -116408 | -100.00% |
| Empty scans | 156563 | 20068 | -136495 | -87.18% |
| Returned admission rows | 844975 | 90004 | -754971 | -89.35% |
| Examined discovery slots | 938910 | 105004 | -833906 | -88.82% |
| Examined occupied slots | 833784 | 0 | -833784 | -100.00% |
| Productive refill elapsed s | 47.485524 | 295.800031 | +248.314507 | +522.93% |
| Filtered refill elapsed s | 46.896059 | 0.024473 | -46.871586 | -99.95% |
| Empty refill elapsed s | 0.003170 | 0.302091 | +0.298921 | +9429.13% |
| Productive refill contained scan s | 21.965120 | 17.741990 | -4.223129 | -19.23% |
| Filtered refill contained scan s | 36.088437 | 0.001110 | -36.087327 | -100.00% |
| Empty refill contained scan s | 0.002741 | 0.238598 | +0.235858 | +8605.83% |
| Native point/bulk read calls | 261028 | 254140 | -6888 | -2.64% |
| Native point/bulk read items | 292511 | 379841 | +87330 | +29.86% |
| Peak sampled publication debt (versions) | 9 | 14 | +5 | +55.56% |
| Peak sampled oldest unfinished ms | 76.337 | 99.674 | +23.337 | +30.57% |
| Peak sampled ingress backlog | 5 | 4 | -1 | -20.00% |
| Drain ms | 13.414 | 41.942 | +28.529 | +212.68% |
| Peak sampled ready tasks | 7 | 2 | -5 | -71.43% |
| Peak sampled blocked tasks | 2 | 1 | -1 | -50.00% |
| Maximum RSS KiB (GNU time) | 33864 | 38556 | +4692 | +13.86% |
| Endpoint debt slope versions/s | 0.0000 | -0.0133 | -0.0133 | — |

| Source / latency ms | Baseline | Markers | Difference | Effect |
| --- | ---: | ---: | ---: | ---: |
| All mean | 25.135 | 39.687 | +14.553 | +57.90% |
| All p50 | 22.114 | 35.219 | +13.105 | +59.26% |
| All p95 | 46.205 | 71.186 | +24.980 | +54.06% |
| All p99 | 59.258 | 82.469 | +23.211 | +39.17% |
| All maximum | 96.682 | 122.739 | +26.057 | +26.95% |
| Price mean | 39.883 | 63.153 | +23.270 | +58.35% |
| Price p50 | 37.227 | 65.535 | +28.308 | +76.04% |
| Price p95 | 55.252 | 77.650 | +22.399 | +40.54% |
| Price p99 | 67.638 | 92.210 | +24.571 | +36.33% |
| Price maximum | 96.682 | 122.739 | +26.057 | +26.95% |
| Variant mean | 23.867 | 37.365 | +13.498 | +56.55% |
| Variant p50 | 21.930 | 34.718 | +12.788 | +58.31% |
| Variant p95 | 35.944 | 51.279 | +15.335 | +42.66% |
| Variant p99 | 44.055 | 61.194 | +17.139 | +38.90% |
| Variant maximum | 66.777 | 90.629 | +23.852 | +35.72% |
| Product mean | 11.654 | 18.544 | +6.890 | +59.13% |
| Product p50 | 11.548 | 17.701 | +6.153 | +53.28% |
| Product p95 | 19.718 | 27.705 | +7.987 | +40.51% |
| Product p99 | 26.194 | 37.768 | +11.574 | +44.19% |
| Product maximum | 48.785 | 67.761 | +18.976 | +38.90% |

## Pair 2: markers followed by baseline

Columns retain baseline/markers order for comparison; execution order was reversed.

| Measurement | Baseline | Markers | Difference | Effect |
| --- | ---: | ---: | ---: | ---: |
| Arrival user CPU s | 157.20 | 125.36 | -31.84 | -20.25% |
| Arrival system CPU s | 41.29 | 37.22 | -4.07 | -9.86% |
| Arrival total CPU s | 198.49 | 162.58 | -35.91 | -18.09% |
| Arrival CPU ms/change | 4.411 | 3.613 | -0.798 | -18.09% |
| Arrival CPU ms/completed input | 1.891 | 1.549 | -0.342 | -18.09% |
| Whole-process user CPU s | 159.02 | 127.40 | -31.62 | -19.88% |
| Whole-process system CPU s | 41.94 | 37.91 | -4.03 | -9.61% |
| Whole-process total CPU s | 200.96 | 165.31 | -35.65 | -17.74% |
| Whole-process CPU ms/change | 4.466 | 3.674 | -0.792 | -17.74% |
| Whole-process CPU ms/completed input | 1.914 | 1.574 | -0.340 | -17.74% |
| Bootstrap CPU s | 2.39 | 2.63 | +0.24 | +10.04% |
| Drain CPU s | 0.07 | 0.08 | +0.01 | +14.29% |
| Reopen/export-check CPU s | 0.00 | 0.00 | +0.00 | — |
| Arrival completed inputs | 104993 | 104991 | -2 | -0.00% |
| Final completed inputs | 105000 | 105000 | +0 | +0.00% |
| Applied record writes (arrival) | 194992 | 284995 | +90003 | +46.16% |
| Commit attempts (arrival) | 81379 | 73933 | -7446 | -9.15% |
| Commits containing writes (arrival) | 79396 | 73452 | -5944 | -7.49% |
| Applied writes including drain | 195000 | 285014 | +90014 | +46.16% |
| Write commits including drain | 79402 | 73462 | -5940 | -7.48% |
| Commit elapsed s (contains waits; not CPU) | 280.607 | 265.707 | -14.899 | -5.31% |
| Admission marker write attempts | 0 | 90003 | +90003 | — |
| Applied admission marker writes | 0 | 90001 | +90001 | — |
| Admitted marker slots | 0 | 105001 | +105001 | — |
| Release marker write attempts | 0 | 109739 | +109739 | — |
| Applied release-containing writes | 0 | 104998 | +104998 | — |
| Released marker slots | 0 | 104999 | +104999 | — |
| Productive refills | 61276 | 36120 | -25156 | -41.05% |
| Filtered refills | 116316 | 2 | -116314 | -100.00% |
| Empty refills | 12 | 596 | +584 | +4866.67% |
| Productive scans | 61276 | 36120 | -25156 | -41.05% |
| Filtered scans | 116316 | 2 | -116314 | -100.00% |
| Empty scans | 156341 | 19941 | -136400 | -87.25% |
| Returned admission rows | 842107 | 90003 | -752104 | -89.31% |
| Examined discovery slots | 935659 | 105004 | -830655 | -88.78% |
| Examined occupied slots | 830531 | 0 | -830531 | -100.00% |
| Productive refill elapsed s | 47.511766 | 296.098314 | +248.586547 | +523.21% |
| Filtered refill elapsed s | 47.015728 | 0.021534 | -46.994195 | -99.95% |
| Empty refill elapsed s | 0.005441 | 0.249561 | +0.244120 | +4486.69% |
| Productive refill contained scan s | 22.082679 | 17.697191 | -4.385488 | -19.86% |
| Filtered refill contained scan s | 36.259165 | 0.000674 | -36.258490 | -100.00% |
| Empty refill contained scan s | 0.004719 | 0.197614 | +0.192895 | +4087.35% |
| Native point/bulk read calls | 260844 | 253444 | -7400 | -2.84% |
| Native point/bulk read items | 292459 | 379743 | +87284 | +29.84% |
| Peak sampled publication debt (versions) | 8 | 14 | +6 | +75.00% |
| Peak sampled oldest unfinished ms | 67.846 | 112.491 | +44.646 | +65.81% |
| Peak sampled ingress backlog | 4 | 5 | +1 | +25.00% |
| Drain ms | 26.754 | 41.035 | +14.281 | +53.38% |
| Peak sampled ready tasks | 7 | 4 | -3 | -42.86% |
| Peak sampled blocked tasks | 2 | 1 | -1 | -50.00% |
| Maximum RSS KiB (GNU time) | 35696 | 39868 | +4172 | +11.69% |
| Endpoint debt slope versions/s | -0.0044 | -0.0178 | -0.0133 | +299.99% |

| Source / latency ms | Baseline | Markers | Difference | Effect |
| --- | ---: | ---: | ---: | ---: |
| All mean | 25.122 | 39.672 | +14.550 | +57.92% |
| All p50 | 22.085 | 35.082 | +12.997 | +58.85% |
| All p95 | 46.267 | 71.289 | +25.022 | +54.08% |
| All p99 | 59.785 | 82.380 | +22.595 | +37.79% |
| All maximum | 107.618 | 143.841 | +36.222 | +33.66% |
| Price mean | 39.919 | 63.161 | +23.242 | +58.22% |
| Price p50 | 37.205 | 65.508 | +28.303 | +76.07% |
| Price p95 | 55.377 | 77.848 | +22.472 | +40.58% |
| Price p99 | 68.992 | 92.523 | +23.532 | +34.11% |
| Price maximum | 107.618 | 143.841 | +36.222 | +33.66% |
| Variant mean | 23.787 | 37.348 | +13.561 | +57.01% |
| Variant p50 | 21.902 | 34.639 | +12.736 | +58.15% |
| Variant p95 | 35.763 | 51.142 | +15.379 | +43.00% |
| Variant p99 | 45.348 | 60.065 | +14.718 | +32.45% |
| Variant maximum | 71.699 | 102.895 | +31.196 | +43.51% |
| Product mean | 11.661 | 18.507 | +6.846 | +58.71% |
| Product p50 | 11.502 | 17.717 | +6.215 | +54.04% |
| Product p95 | 19.892 | 27.465 | +7.573 | +38.07% |
| Product p99 | 26.270 | 37.278 | +11.009 | +41.91% |
| Product maximum | 48.941 | 91.979 | +43.039 | +87.94% |

## Interpretation and decision

**Storage filtering works and net CPU improves in this workload.** Returned
admission rows fell about 89%, and almost all filtered refills disappeared.
These savings exceeded the CPU cost of acquiring/releasing markers in both
orders. This is stronger evidence than scan counts alone. Native point/bulk
read items nevertheless increased about 30% because acquisition adds authoritative
reads; fewer scans did not remove all read amplification.

**Extra record writes did not mean more SQLite commits here.** About 90000
additional applied record writes per arrival interval raised logical write work
46.16%. The write combiner grouped the delayed work differently: write-containing
commits fell about 7.5%, and commit attempts about 9%. This is an observed
pipeline effect under unchanged combiner settings, not a guarantee for other
loads or storage latency. Release costs are included, including invalidated
preparation, source CAS retries, and final reconciliation.

**The savings move cost onto the admission path.** Productive refill elapsed
time rose from about 47s to about 296s out of 300s; contained scan time fell.
The new marker commit barrier is inside these refill spans. This is consistent
with the higher publication latency and lower observed ready inventory; it is
not a CPU decomposition or a claim that workers were starved for 296 seconds.
Arrival CPU falls by about 35–36s while offer-to-publication p95 rises about
25ms. Mean and per-source typical/tail latencies also rise in both pairs.
The endpoint samples show no sustained debt growth, and every trial drains,
but short sampled peaks and two pairs do not qualify capacity or fairness.

No publication-latency SLO or approved CPU-for-latency exchange was supplied.
The conservative decision is to preserve current publication behavior and
**discard the provisional protocol change**, including its marker schema field,
experimental constructors, harness switch and experimental tests. Original source
hashes were restored and checked. The normal reference design retains volatile
admission with durable demand/coverage and no entity admission ownership markers.

This decision does not erase the repeatable CPU benefit. If a later workload
explicitly accepts roughly 71ms p95 rather than 46ms at this offered rate, the
result is a credible reason to revisit the experiment. Define that latency budget
first, then compare acquisition implementations and more offered rates, bursts,
resolver fanout/page counts, project mixes and fairness cases. Only a selected
tradeoff would justify designing lifetime/owner fencing, abandonment repair,
index/reopen semantics and crash-injection qualification. None of those recovery
properties was implemented or validated here, and no production adoption is claimed.

## Correctness and retention

The full suite passed with 190 tests and three existing ignored cases, plus six
sustained-harness tests, formatting and strict all-target Clippy. This includes
four focused marker tests and nine existing concurrent invalidation fixtures
adapted for the experimental constructor. The fixtures cover marker-before-dispatch,
independent slots, nonfinal pages, newer demand, record recreation, changed
preparation, cancelled ingestion, overlapping updates, uncertain demand writes,
failed reads and malformed propagated-write acknowledgements. In the experimental
copy of the fixtures, the restart assertion was replaced with retained-demand
verification because repair is explicitly deferred. The reference recovery tests
remain unchanged.

After discarding the variant, the restored reference source passed its 177-test
suite (three existing ignored cases), six sustained-harness tests, formatting and
strict all-target Clippy again. The original implementation files matched the
pre-experiment source hashes. Only this report, its index entry and the experiment
plan's status changed in the final working tree.

The 10-second smoke independently verified 1500 changes, exact ordinal coverage,
offer/publication timestamps, recalculated per-source latency percentiles, final
outputs/coverage, and zero remaining markers. Every five-minute trial undergoes
the same independent raw checks and observation-accounting checks. Counters for
marker admission/release are checked through drain, including bootstrap balance.

One pre-measurement baseline launch failed because Bash interpreted `time` as a
keyword; it exited before starting the workload. The GNU time invocation was
corrected. No measured workload trial failed or stalled.

The restored release executable was rebuilt and matched the original baseline's
SHA256 above. Raw traces, observation events, SQLite backends, source/executable
manifests, working diffs, process manifests, timing logs and one-off analysis
scripts were generated in fresh trial directories under
`/tmp/ripple-admission-experiment`. They were independently verified, then removed.
Only this final report and its experiment-index link remain as benchmark artifacts.
