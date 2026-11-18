# Discovery productivity and publication tails

Subsequent scope correction: these measurements used drivers that inspected
coordinator live-ID/cursor state to guide worker result handling. The
[worker protocol](../../worker-protocol.md) now removes that dependency through
explicit assignments and bounded submission receipts. The original correctness
oracles and recorded timings remain historical evidence for that earlier
in-process harness; they do not validate an external worker protocol or establish
performance of the corrected drivers. No timing table below has been rewritten.

Execution date: 2026-11-13. This report runs the next experiment in
the former `test-plan.md` (since removed), stages A and B. The implementation under
observation retains separated SQLite write/point-read/scan connections,
independent bounded read/write combiners, unbatched scans, WAL/FULL, existing
scheduling, task sizing, source invalidation and ready-queue behavior.

## Workload and verification

Every process uses a fresh backend: 150 changes/s, 1024 chains, equal
Price/Variant/Product counts, interleaved trace/seed17, max-latency policy,
ephemeral execution, four sequential task workers and zero injected callback
delay. Task limits are 32 inputs/1 MiB, ready target/watermark 8/4, sparse retry
10 ms, actor operations/mailbox 16/128, ingress 64, generator capacity 4096,
zero stability and logical time MAX. Native reads and existing byte limits stay
fixed. SQLite detailed timing is on in both observation settings.

Formatting, strict all-target Clippy, the full default suite including process
recovery, six sustained-example tests and three policy-probe tests passed in the
pinned Nix shell. Added fixtures check actual admission filter identities,
missing validation rows, scan/refill ID grouping across cursor wraps, installed
queue input counts, duplicate full-queue wakes, bounded event count/bytes and
explicit overflow accounting. A two-second smoke independently verified all
300 changes, final source/output versions, durable coverage/idle reopen and zero
diagnostic drops before the screens.

The retired runner used separate smoke, overhead-screen and observation stages.
An inherited experiment lock prevented overlapping cooperating runners. The
campaign recorded process names, exact order, environment, executable/source
hashes, the working diff, deterministic workload trace and actual offer times.
No builds, tests, profilers or other experiment processes overlap measurement.

All completed runs independently verify exact ordinals, source labels, offered
multisets, per-change latency statistics and final outputs/coverage. Diagnostic
verification reconciles filter partitions, installed queue inputs/tasks and
refill IDs, and rejects event overflow. Concurrent ingestion can apply offers
in a different order from their ordinals. Arrival-only CPU uses Linux user/system
counter differences at the recorded phase boundaries, with CLK_TCK=100 here.
Whole-process GNU time also includes bootstrap, drain, reopen, export and exit.
Boundary snapshots are sequential, not an atomic view of concurrent work.

## Instrumentation screen

Two 60-second pairs, ordered off/on then on/off. Each run independently verified
9000 changes, 21000 completed inputs, zero drops, final outputs and idle reopen.
All use the same offered trace and detailed SQLite timing setting.

| Pair/order | Observations | Arrival CPU s | Whole-process user + system s | Publication p95 ms | Assigned tasks during arrivals | Native pending scans during arrivals |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1, first | Off | 37.84 | 30.98 + 8.74 | 46.074 | 18770 | 66943 |
| 1, second | On | 39.48 | 32.66 + 8.86 | 45.805 | 18794 | 66933 |
| 2, first | On | 39.32 | 32.75 + 8.55 | 46.633 | 18722 | 66537 |
| 2, second | Off | 38.16 | 31.45 + 8.61 | 45.460 | 18791 | 67001 |

On versus off arrival CPU effects are +4.33% and +3.04%; whole-process effects
are +4.53% and +3.10%. P95 effects are -0.58% and +2.58%. Task effects are
+0.13% and -0.37%; scan effects are -0.015% and -0.69%. No observed CPU or p95
effect crosses the predeclared 5% investigation threshold. No additional
instrumentation pair or sampling change is required by that screen. Two short
pairs cannot establish negligible overhead statistically; detailed traces remain
instrumented observations. The on runs retain 4754 and 4782 diagnostic events
respectively, with zero drops. Their maxima are 99.98 and 90.38 ms; the off maxima
are 92.05 and 94.77 ms.

## Five-minute observation

The 300-second process acknowledged all 45000 offers (15000 of each source type),
verified all exact ordinals and final outputs/coverage, and reopened idle. It
completed 105000 inputs and assigned 94163 tasks including drain. There were no
failed, interrupted or excluded performance runs in this campaign. Across smoke,
screens and observation, all 81300 changes independently passed verification.

| Publication source | Count | Mean ms | p50 ms | p95 ms | p99 ms | Maximum ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 45000 | 25.120 | 22.083 | 46.164 | 59.553 | 115.383 |
| Price | 15000 | 39.895 | 37.134 | 55.052 | 70.977 | 115.383 |
| Variant | 15000 | 23.811 | 21.929 | 36.013 | 45.553 | 75.924 |
| Product | 15000 | 11.652 | 11.462 | 19.690 | 26.889 | 55.757 |

These exact original-offer-to-all-affected-output observations include drain.
P50/p99 were additionally checked from raw rows for every run after measurement;
original verification already independently checked count/min/mean/p95/max and
source labels. Monotonic offered/published timestamp differences also match raw
nanosecond latencies. Actual offer emission times were recorded separately from
the deterministic trace; no planned-time substitution is used.

Arrival user+system CPU was 196.15 s: **4.359 ms per acknowledged change** and
**1.868 ms per completed arrival-interval input** (104995 inputs). Whole-process
GNU time was 156.97 user + 41.56 system = 198.53 CPU s, with 301.71 s elapsed
and peak RSS 34012 KiB. Boundary differences identify 2.30 CPU s before arrivals,
0.07 s in drain and less than one 10 ms counter tick in reopen. The remaining
rounding/export/exit difference must not be hidden in an arrival-only comparison.

One-second samples peaked at seven missing versions, 65.9 ms oldest dirty age
and four queued ingestion acknowledgements. The post-warmup endpoint debt slope
was zero versions/s; acknowledgement rate was 150.003/s. Drain took 17.8 ms and
finished with no debt or unfinished publications. Sampled queue peaks were six
waiting tasks, 3419 serialized bytes and three blocked tasks; 79/300 samples had
no waiting tasks. These are sampled boundaries, not continuous peaks or a
measure of eligible-worker starvation. Cumulative queue peaks including bootstrap
were eight tasks and 129728 bytes. No queue error occurred; the owner peaked at
11 active operations against its limit of 16. The exact-latency fixture retains
per-change observations until export, so its finite-run RSS does not qualify
unbounded-duration memory behavior.

## Discovery productivity and wake review

The following counts subtract the before-arrival observations from the
arrival-stop observations. Row, work-slot, input, task and native-call units
remain distinct.

| Admission observation | Count | Fraction |
| --- | ---: | ---: |
| Completed refills | 177871 | 100% |
| Productive refills | 61431 | 34.537% |
| Rows but no installed inputs | 116431 | 65.458% |
| No rows across the refill | 9 | 0.005% |
| Productive scans | 61431 | 18.373% of admission calls |
| Nonempty scans with no installation | 116431 | 34.822% |
| Empty scans | 156494 | 46.804% |
| Admission scan calls | 334357 | Idle/oracle calls: 0 in this interval |
| Returned pending rows | 843595 | 18.747 rows per acknowledged change |
| Examined discovery work slots | 937675 | 100% of discovery filter partition |
| Occupied slots | 832503 | 88.784% |
| Ineligible slots | 0 | 0% under logical time MAX |
| Provisional candidates | 105172 | 11.216% |

A wrap can issue an empty scan and then a productive/filtered scan. Therefore
46.8% empty scans does **not** imply 46.8% empty refills. Cursor advanced through
843595 rows and wrapped 156485 times. One admission scan was not yet classified
at the arrival-stop snapshot; independently timed queue snapshots and diagnostic
boundaries differ by two refill calls. Terminal accounting after shutdown/reopen
reconciles **334519/334519 admission scans** and **177997/177997 started/completed
refills**, including bootstrap/drain. This is boundary skew/in-flight work, not
an unclassified terminal outcome or discarded observation.

Selected validation examined 105136 work slots: 105120 candidates, 16 occupied,
zero ineligible. It found no missing/changed provisional slot in this fixture.
Packing left 69 candidates unselected across refill calls; this count includes
policy/task-count/packing limits and must not all be called a byte exclusion.
There were 105103 planned inputs, 56 rejected as stale at installation, and
105047 installed inputs. Queued invalidation removed 48 installed inputs,
leaving 104999 assigned at the arrival boundary. After drain, 105048 prepared
inputs equal 105000 completed plus 48 cancelled; stale-before-installation inputs
are separate. Assigned arrival tasks averaged 1.115 inputs. Small tasks remain
a competing source of actor, result and commit work.

| Wake/progress observation | Arrival count |
| --- | ---: |
| Wake calls | 233360 |
| Calls while request flag already set | 232843 |
| Suppressed above watermark | 463 |
| Ingestion completion calls | 45000 |
| Result-settlement calls | 94158 |
| Pull calls | 94162 |
| Invalidation calls | 40 |
| Explicit logical-time / reconciliation calls | 0 / 0 |
| Watermark crossings | 2932 |
| Changed-demand notifications | 89999 |
| Refills seeing a changed wake generation in flight | 89763 |
| Starts with productive-continuation cause pending | 61466 |
| Starts with sparse-retry cause pending | 74907 |

The last two cause counts overlap other causes. A wake can bring a pending sparse
retry forward; the sparse-cause count is not a count of timer-expiry refills.
Reason sets record observed calls since the previous start, including suppressed
calls, rather than proving a unique trigger. Invalidation and demand notifications
are also different boundaries. No-op time calls are counted as calls even when
logical time does not advance.

Of 8143 sampled arrival work-slot visits, 7225 revisited the same
lifetime/revision/latest-demand signature. **7224 of those 7225 were still
occupied.** There were 918 new-demand/revision observations and no visit-history
evictions. The sample uses nine chains out of 1024 and 36 retained work-slot
entries; it cannot establish global oldest-demand visibility. Combined revisit
histograms mix short occupied revisits with later revisions: their p95 upper
bound is 8.59 s and must not be interpreted as 8.59 s waiting for the same demand.

Using sampled native ingestion commit IDs, exact logical demand timestamps and
matching source-entity candidates, all 395 sampled source changes have a linked
first-discovery and assignment observation. Commit-to-first-discovery p50/p95/max
was 0.832/1.607/5.317 ms; commit-to-first-prepared-source-slot assignment was
1.944/11.381/23.712 ms. Price can have multiple eligible source slots: this takes
the first slot, not every downstream output. Assignment timestamps are delivery
attempts; the fixture has no cancelled pulls. These measurements cover newly
durable, immediately eligible fixture demand, not global fairness or an arbitrary
eligibility predicate. They do not replace original publication latency.

## Storage cost and tail review

| Arrival cost/capacity observation | Value |
| --- | ---: |
| Native point/bulk read calls / returned items | 263223 / 292487 |
| Commits with applied writes / applied record writes | 79363 / 194994 |
| Explicit native commit attempts, including no applied writes | 81399 |
| Applied writes per write-containing commit | 2.457 |
| Write-containing commits per acknowledged change | 1.764 |
| Owner busy elapsed seconds | 23.306 |
| Aggregate concurrent operation elapsed seconds | 1370.514 |

Operation elapsed spans overlap heavily and are not process CPU. Likewise, the
following connection-operation spans contain their commit intervals; do not sum
columns or add these totals to owner/process time.

| SQLite lane | Executor wait s | Mutex wait s | Connection-operation s |
| --- | ---: | ---: | ---: |
| Write | 2.545 | 0.029 | 288.093 |
| Point read | 7.353 | 0.075 | 18.976 |
| Scan | 9.612 | 0.085 | 37.139 |

Explicit native commit-call elapsed time was 280.524 s, about 3.446 ms per
attempt. Connection mutex waiting is small with separated lanes. Commit-call
elapsed time dominates the serialized writer's occupied span in this run, but
it is neither CPU time nor proof of device service or a historical tail cause.

| Diagnostic duration | p95 upper bound ms | Maximum upper bound ms |
| --- | ---: | ---: |
| Admission/idle scan | 0.524 | 4.194 |
| Refill | 1.049 | 8.389 |
| Writer request entry through native-batch start | 4.194 | 33.554 |
| Native explicit commit | 4.194 | 33.554 |
| Cursor wrap interval | 8.389 | 33.554 |

Bounds use the fixed log2 nanosecond histograms; they are not exact individual
percentiles or additive phase budgets. Writer entry-to-start includes mailbox
backpressure plus accepted queue residence; individual retained records split
entry/acceptance/start. Native records separately timestamp executor dispatch,
mutex acquisition, transaction start, commit start and completion.

**No commit reached 50 ms and no publication reached 200 ms.** Consequently no
threshold-tail timelines exist to attribute, and the historical 551 ms commit /
1236 ms publication outliers were not reproduced. Do not lower thresholds after
seeing this run or interpret absence here as their impossibility. The run retained
21915 sampled/context events including bootstrap/drain, zero dropped/oversize
events and zero visit-history evictions. These include 1372 refill start/completion
pairs, 2395 linked writer/native-commit records, 954 assignment and 395 sampled
publication events. The latter 395 source changes are 0.878% of offered changes;
retention also includes bootstrap and tasks sharing a sampled chain. Sampled IDs
link source ingestion writes and leaf preparation/assignment/publication. Complete
version-specific downstream dependency reconstruction remains limited; shared
chain IDs or temporal overlap alone would not prove a slow commit caused a tail.

## Decision

**H6 is unresolved as an avoidable-CPU hypothesis.** Repeated discovery of occupied
work is directly supported, and its volume is large. This run does not establish
that those scans can be removed by merging redundant requests. The current
`requested` flag already merges calls before the next refill, and wake-generation
changes during discovery intentionally force prompt follow-up. Many visits also
advance/wrap the bounded cursor while other slots settle. Neither the 232843
already-pending calls nor the 65.5% filtered refills are a count of safely
removable refills. There is no demonstrated 15% CPU improvement or paired
uncertainty estimate for an optimization.

**H4 remains unresolved for publication tails.** There is no linked explanation
of the historical outliers, and no new threshold-tail correlation can be estimated
because no threshold event occurred. The substantial commit-call span is a cost
lead, not a causal tail explanation. New timings are not pooled with the removed
historical raw evidence.

Keep the current scheduling, task sizes, ready queue, sparse retry and accepted
storage implementation. The stage C condition was not established, so no refill
coalescing variant, its five paired blocks, or later policy/capacity/adaptive
sweeps were run. The observational run was neither storage-stall dominated nor
terminally unclassified; the plan does not require another unchanged run in this
case. Before changing wake semantics, identify a specific redundant transition
that preserves in-flight wakes, cursor progress and bounded repair, and prove
it with the prescribed gated progress tests. The measured small tasks, result
work, point reads and writer commits remain competing cost explanations. These
observations justify further targeted cost investigation, not a production
optimization or capacity/global-latency claim.

## Provenance and artifact handling

Host: Intel N100, x86_64 NixOS/Linux 6.18.60, ext4 for both the repository and
temporary backends (`/dev/sda2`). This is one host/storage environment, not a
cross-device or capacity qualification. The development environment and inputs
in `flake.nix`/`flake.lock` were unchanged.

Measured base revision: `08be52da747b24ede9037a0bc862eecc67454910`, with the
instrumentation working tree recorded by the runner. Release executable SHA-256:
`30e2b0c8f8e484bd1ccba5c8dc85455e055058c02d0235db77d4bf43e5b25a1a`.
The primary workload trace SHA-256 is
`878e4b4b91d481c09860057298a52b4f9c7fc265f4330d276b058c517c0ac513`
(CRC32 `7ab53949`). The primary source-manifest SHA-256 is
`12ee0da75cfd4950653c729d1a7445b105b68d6dc43dcbb6cb604390f6c34ebc`.
All four 9000-offer screen traces shared SHA-256
`c4b9a5efd6e404244a2a566c6cb54cea8e716078b7d37d8a9f9ce6c4c2155ab6`.
Source hashes matched at the end of every campaign stage. After measurement,
additional raw percentile checks and a semaphore-gated overlapping-wake fixture
were added and passed; measured production code/executable did not change.

Fresh temporary campaigns were `ripple-discovery-smoke-20261113-a`,
`ripple-discovery-screens-20261113-a` and `ripple-discovery-observe-20261113-a`.
Raw backends, offers, traces, events, provenance and verification output were
created only under `/tmp`, independently verified and reviewed before cleanup.
Only final reports, authoritative implementation documentation, engine
instrumentation and regression tests remain. One-off analysis and verification
scripts were removed; their calculation definitions and measurement scope are
recorded in the tables and text above.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
