# Sustained mixed-source load: capacity and outstanding bottlenecks

This historical campaign used the previous first-fit selector. The subsequent
[round-robin/max-latency comparison](policy-comparison/README.md) records the
implemented policies and exact per-change publication latency. The older
measurements and saved starvation probe below remain unchanged.

**150 source changes/s was the highest tested rate that completed the five-minute
qualification with bounded observed ingress and publication debt.** At 200/s,
ingestion kept up but some outputs remained stale for the entire 60-second stage.
Raw ingestion peaked near 1000 acks/s under overload; that is not usable end-to-end
throughput. These results bracket a workload-specific stability boundary between
150 and 200/s; they do not establish an exact universal maximum or a latency SLO.

The most actionable finding is **task selection**: first-fit class selection can
starve other work, and candidate revalidation accounts for roughly 69% of point
reads. SQLite's shared connection/write path is also heavily occupied. The
journal and the short actor state transitions are not the largest measured
limits in this profile.



## Workload and measurement contract

- Local SQLite WAL/FULL coordination storage and synchronized file journal,
  on the same ext4 filesystem (`/dev/sda2`). No network services.
- 1024 product chains: 1024 Prices, 1024 Variants, 1024 Products; 2048 output views.
- Uniform round-robin changes at all three levels. Source kind is ordinal%3 and
  product is ordinal%1024, covering all 3072 source/type pairs rather than issuing
  three consecutive changes to the same product. The generator rejects product
  counts divisible by 3, where that mapping would not cover all pairs.
- Exactly four task worker slots, sequential input processing, zero simulated
  processing delay, task cap 32 inputs/1 MiB, coordinator operation limit 16.
- Source, resolver and publication are ideal in-memory mocks. Payload changes
  are represented by source-version counters. The mock materializer snapshots
  all contributing versions and publishes under the same brief mutex, returning
  an exclusive global visibility boundary. Coverage is never inferred from a
  timestamp loaded after unrelated reads. Workers therefore cannot falsely
  erase publication debt. Graph/relationships are fixed; deletions are not tested.
- Stability periods are explicitly zero and logical scheduling now is MAX,
  making demand eligible immediately. Logical source ticks increase per accepted
  source mutation and are separate from wall-clock latency measurements.
- Open-loop pacing on a 10 ms timer. Offered count catches up with elapsed time;
  it does not wait for each acknowledgement. A 4096-entry input queue plus at most
  64 ingress jobs bounds memory. Full-queue offers are counted as dropped rather
  than silently lowering the offered load. Only accepted jobs mutate mock source
  state immediately before invoking ingestion; dropped offers do not create
  unnotified source changes.
- Bootstrap builds all outputs before counters and actor metrics are reset.
  Every stage uses fresh backend state, drains afterward, verifies every output
  version against source truth, and reconstructs engine state to check idle replay.
  This is not a power-loss test or a persistent destination implementation.

Native `TimedStore`/`TimedJournal` wrappers sit **inside** write combiners;
logical wrappers sit outside them. They preserve the trait outcomes and record
counts/items/failures, elapsed call time and conservative latency histograms.
Native timings still include blocking-executor/connection waits; they are not
fsync-only or device-service time. Ingestion, selection, application and snapshot
spans are recorded independently at coordinator calls. Per-second rows retain
both metric layers and source/publication debt. Instrumentation adds overhead;
no uninstrumented comparison was made.

All accepted timing stages ran serially without builds/tests alongside them.
The implementation stayed frozen; the discovered scheduler defect was not fixed
between calibration and qualification. Sources are captured in
sources.sha256 (historical artifact removed).

## Capacity search

The first pass tested 50/100/200/400/800/1600/3200 changes/s for 20 seconds each.
Longer 60-second stages tested 75/100/150/200/400 to distinguish transient queues
from persistent publication starvation. A final 300-second run used 150/s.

Selected observations at the end of the arrival interval:

| Offered changes/s | Duration s | Ingestion result | Oldest dirty output s | Interpretation |
| ---: | ---: | --- | ---: | --- |
| 50 | 20 | All 1000 acked | 0.31 | Low publication lag |
| 100 | 60 | 5999/6000 acked;1 inflight | 16.68 | Bounded debt, pronounced scheduling lag |
| 150 | 60 | 8999/9000 acked;1 inflight | 4.89 | Candidate for qualification |
| 150 | 300 | 44998/45000 acked;2 inflight | 12.34 | Qualified observed steady state, poor worst-case lag |
| 200 | 60 | 11998/12000 acked;2 inflight | 59.84 | Publication starvation despite stable ingress |
| 400 | 60 | All 24000 acked | 60.00 | Publication debt grows; not sustainable end-to-end |
| 800 | 20 | 15994/16000 acked | 19.96 | Nearly all output views stale |
| 1600 | 20 | 20087 acked;7763 offers dropped | 20.00 | Ingress and publication overload |
| 3200 | 20 | 19811 acked;40031 offers dropped | 20.00 | Ingress and publication overload |

The end-point `trend` fields in summaries compare two samples and are diagnostic,
not a stationarity proof: dirty-age/debt curves are sawtoothed. Qualification uses
the complete time series and 30-second windows, not an endpoint slope alone.
Catalog cardinality affects coalescing and the scheduler defect. A separate
32-product smoke test at 100/s exposed faster starvation; it is not part of the
1024-product capacity claim.

## Five-minute result

- **45000 offered and eventually acknowledged:**15000 Price,15000 Variant,
 15000 Product changes. No drops or backend failures.
- Offered interval 300.009 s; actual offer rate 149.995/s, acknowledgements 149.989/s
  before the last two in-flight changes drained.
- Maximum sampled accepted-but-unacknowledged backlog: **5 changes**.
- **99337 completed entity inputs in 8382 durable tasks** including tail drain,
  averaging about 11.85 inputs/task. Logical work coalesces: without coalescing,
  these 45000 events would require 105000 inputs in this graph. Do not call the
  input-execution rate the source-change throughput.
- Resolver callbacks:15000 Price→Variant and 29401 Variant→Product.
  Refresh callbacks:15000 Price views and 39936 Product views.
- Final drain **0.386 s**, followed by zero dirty outputs, zero missing versions,
  all 45000 accepted changes acknowledged, and an idle engine replay.
- Peak worker slots **4**, with sequential entity callbacks and no injected delay.

Publication debt stayed bounded in the observed run: mean missing-version debt
was 451 in the first full 30-second window and 454 in the last; a temporary window
peaked at 625 before falling again. Maximum sampled debt was 1284 version steps.
This passed the empirical steady-state criterion; no hard fairness guarantee
follows from that finite test.

Latency quality is much worse than ingestion throughput suggests: maximum
sampled oldest-dirty age was **32.03 s**. Its time-sampled mean was 11.14 s and its
95 th percentile 22.79 s. These are statistics of the once-per-second **oldest output
age**, not per-change latency percentiles. Sampling can miss between-sample peaks.
The end-of-arrivals state still had 450 dirty views; this did not grow without
bound and all cleared on drain, but it is a real scheduling problem.

Raw process time, including bootstrap/drain/replay, was 304.901 s real,
86.736 s user and 34.159 s system CPU. This is approximately 0.40 CPU cores averaged
over the process lifetime, not a profile of individual coordinator functions.

## Where time went

Arrival-interval phase spans, excluding bootstrap and tail drain:

| Coordinator call | Calls | Cumulative elapsed s | Mean ms | Conservative p95 upper bound ms |
| --- | ---: | ---: | ---: | ---: |
| Ingestion API | 44998 | 423.31 | 9.407 | 33.55 |
| Task selection/admission | 6225 | 249.14 | 40.023 | 134.22 |
| Result application | 8359 | 396.50 | 47.433 | 134.22 |
| Registry snapshots | 14585 | 3.02 | 0.207 | 1.05 |
| Ideal worker callbacks | 98727 | 0.087 | 0.000882 | 0.0082 |

The logical phases overlap and include their backend calls. Ingestion API time
starts at invocation, excluding the bounded generator queue before dispatch.
**Do not add these totals or interpret them as CPU percentages.** Selection is
one awaited driver call at a time:249 s means the admission/refill path spent
roughly 83% of the 300 s interval inside that call, even while other operations ran.

Native backend-call layer during arrivals:

| Operation | Calls | Items | Cumulative elapsed s | Mean call ms |
| --- | ---: | ---: | ---: | ---: |
| SQLite conditional-write batch | 53674 | 190941 | 251.12 | 4.679 |
| Journal append batch | 22725 | 205812 frames | 103.73 | 4.565 |
| Entity get | 615028 | 615028 | 484.07 | 0.787 |
| Pending-index scan | 7291 | 423376 candidates | 23.89 | 3.276 |

The single native CAS writer was inside a backend call for about **84%** of wall
time; the journal writer for about **35%**. These overlap, and CAS call time
includes connection/executor waits. They are not device utilization measurements.
The write batches averaged only 3.56 attempted entities each despite a 256-item
backend limit, because traffic, reads and dependency phases determine readiness.

The serialized actor's short transition time was **4.72 s /1.57%** of wall time.
Its cumulative operation time was 1063.30 s (overlap/I/O included); mailbox wait
summed to 1.54 s. Average outstanding operation intervals were about 3.54, with a
peak of 11 against limit 16. The ownership loop is not the main saturated component.

Including the tail, there were 191713 CAS attempts and 188029 known applied entity
writes. With no unknown/error outcomes, the 3684 difference represents conflicts,
about 1.9% of attempts. There were 53637 known CAS commits and 22778 append syncs.
A total 207056 execution journal records were appended:
8382 task creations +2×99337 per-input completion/reconciliation records.

## Outstanding bottlenecks and recommended order

### 1. Fairness across compatible work classes

The scheduler consumes a bounded ordered candidate window and packs first-fit
compatible tasks. With one free task slot, it can repeatedly pick a replenished
Price class and skip older Product/Variant work. When the scan consumes the
whole small pending set, the cursor wraps and recreates the same bias.

The deterministic probe (historical artifact removed) uses only two entity records and
one available task slot. **64 Price selections admitted no Product work.** Product
was admitted in the first selection after Price replenishment stopped. There is
no backend saturation or expensive worker needed for this result. This confirms
a policy defect rather than merely hypothesizing it from latency.

Next fix: select fairly across full compatibility classes/project scopes, then
order inputs within a class by original age/deadline. Preserve full compatible
tasks and all per-input durability barriers. Moving the row cursor alone is not
enough because different work slots share a row. Add a replenishment regression
that requires bounded service for competing classes, then rerun these stages.
No fairness fix was included in these measurements.

### 2. Candidate revalidation amplifies reads and stalls refill

The pending scans returned 423376 rows, and selection re-fetches candidates before
packing tasks. In this workload there are no deletions and at most 128 active task
inputs, so the fixed 256-record lookahead is consumed without the 1024-input cap
truncating it. Approximately**69%** of the 615028 point reads are therefore selection
revalidation reads, not ingestion or result mutation reads.

These are counted reads, not 69% of read time: per-call queueing differs. The
40 ms mean selection span and 83% awaited-refill occupancy make this a substantial
critical path. The coordinator currently hydrates candidates that may then be
skipped because their slots are occupied or the one returned group is full.

Next experiment: choose provisional compatible groups from the candidate window,
skip already-owned slots, and authoritatively revalidate only the inputs actually
being admitted, refilling misses as needed. Retain compatibility-aware lookahead
so an alternating window can still fill a task. This reduces redundant reads
without removing lifetime/revision checks or requiring a journal index.

### 3. SQLite read/write coupling and batch formation

The backend shares one connection/mutex for gets, scans and commits. Reads can
wait behind durable commits, and the selection's sequential gets repeatedly enter
that queue. CAS requests become ready only after reads, so this can also limit
opportunistic write grouping. Native CAS-call occupancy is already high while
the journal is appreciably lower.

After fixing selection, evaluate separate WAL readers or bounded native bulk
reads, then remeasure commit grouping and writer queue/service time. The public
store still needs only per-record atomic CAS; this does not require introducing
cross-record transactions as a backend contract. Timings here do not isolate
connection wait from SQLite commit/fsync service, so a direct commit/service
probe would strengthen attribution before backend-specific tuning.

## Reproduce and inspect

The executable is [examples/sustained.rs](../../../examples/sustained.rs).
Telemetry wrappers are [src/telemetry.rs](../../../src/telemetry.rs). The admitted
model and five-minute source-version oracle were independently reviewed; four
telemetry forwarding/delta tests pass. The complete suite now passes 120 regular
tests, formatting and strict all-target Clippy.

Historical reproduction commands using removed experiment artifacts were retired.


Use a fresh directory. `RIPPLE_LOAD_RATE`, `SECONDS`, `PRODUCTS`, `OPERATIONS`,
`INGRESS` and `DIR` have the `RIPPLE_LOAD_` prefix. Defaults are400/s,20s,1024products,
16 operations and 64 ingress jobs. Stage summaries/samples are retained beside their
backend files; backend directories are ignored by Git to avoid committing large
mutable databases/journals.

Artifacts:

- Five-minute summary (historical artifact removed),
  compact analysis (historical artifact removed),
  stability windows (historical artifact removed),
  300per-second samples (historical artifact removed),
  timeline SVG (historical artifact removed),
  process CPU/time (historical artifact removed).
- Calibration directories `calibration-{50,100,200,400,800,1600,3200}` contain
 20-second samples/summaries; `refine-{75,100,150,200,400}` contain60-second ones.
- Fairness probe (historical artifact removed), analysis program (historical artifact removed),
  source checksums (historical artifact removed).

The evidence establishes a validated point and a tested failing upper point for
this machine/workload, not a production capacity guarantee. Poor publication
fairness remains visible even at the validated throughput and should be corrected
before claiming a useful output-latency envelope.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
