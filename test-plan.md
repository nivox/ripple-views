# Work selection and execution: validation and experiment plan

Status: Phase 0 audit and instrumentation screens executed; Phase 1 repeated
baseline executed with a failed repeatability gate. Phase 2 benchmark controls
and initial contribution screens executed; promoted claims and Phases 3–5 remain gated.
The H6 discovery-productivity and H4 tail-observation stages A/B below have now
executed with the consolidated storage design held fixed; see the
[final report](docs/benchmarks/discovery-productivity/report.md). H6 avoidability
and H4 historical-tail attribution remain unresolved; stage C is not justified.
The subsequent [worker protocol correction](docs/worker-protocol.md) changed the
drivers to use assignments and submission acknowledgements instead of internal
state inspection. Its correctness gates passed; new performance claims require
fresh baseline/observer screens with that protocol, rather than pooling old runs.
The contracts in [docs/](docs/README.md) remain authoritative. This plan tests
the [execution modes](docs/task-execution.md), [ready queue](docs/ready-queue.md)
and [scheduling policies](docs/scheduling.md), and identifies which changes to
implement next. Do not run the entire matrix before reviewing each phase.

## Next experiment: discovery amplification and publication tails

Status: stages A/B executed. Two overhead pairs passed their screen; the
five-minute run verified all 45000 changes with zero diagnostic drops. Repeated
occupied-slot discovery was observed, but safely removable wake redundancy was
not established; no refill-coalescing variant was run. No commit/publication
crossed the predeclared diagnostic thresholds, so historical outliers remain
unattributed. See the [final report](docs/benchmarks/discovery-productivity/report.md)
for accounting, costs, limitations and the decision. Keep the
accepted [storage design](docs/batching.md#storage-batches): separate file write,
point-read and scan connections, independent bounded read/write combiners,
unbatched scans and WAL/FULL. Do not restore shared-connection or direct-read
controls. Keep the current policy, task sizing and ready-queue behavior fixed
during the observational stage.

### Evidence and questions

The [last matched five-minute pair](docs/benchmarks/read-lanes/load-comparison.md)
verified 45000 changes per configuration at 150/s. Compared with shared/off,
separated/on reduced p95 from 180.71 to 48.24 ms, but increased process CPU 39.3%,
pending scans 10.23 times, returned rows 4.06 times and refills 8.10 times.
Admitted tasks nearly doubled for the same 105000 completed inputs. Maximum
publication latency increased from 290 ms to 1236 ms; the largest observed explicit
commit was about 551 ms versus 30 ms. These are leads, not causal attribution.
Transient raw results were removed; the written report is historical context,
not a baseline to pool with new measurements.

Primary question, H6: does repeated discovery consume avoidable CPU through
unproductive scans or refills? Secondary question, H4: do publication outliers
coincide with slow writer queueing/commits, discovery delays or another phase?
An unproductive scan is not automatically avoidable: cursor progress, concurrent
mutations and bounded repair can require it. More tasks, point reads and commits
are competing explanations for the CPU increase and must remain visible.

### A. Add observations without changing scheduling

Record arrival-only counter deltas separately from bootstrap, drain and reopen.
Use a shared monotonic run clock for timestamped observations.

| Boundary | Required observations |
| --- | --- |
| Discovery scan | Calls, rows, duration, cursor advance/wrap, and caller purpose: admission, idle/oracle check or other. Associate admission scans with a refill ID; a refill may perform multiple scans. |
| Candidate processing | Mutually exclusive outcomes at each filter stage: occupied, ineligible, selected, stale/missing after validation, or excluded by input/byte limits. Record validation calls/items and inputs ultimately installed. Keep row, work-slot and input units distinct. |
| Refill | Requested, started and completed timestamps; trigger reasons; pending wake generation at start/end; scans, rows, installed tasks/inputs, stale discards and limiting condition. Distinguish empty scans, rows yielding no installation and productive installation. |
| Wake | Count reasons at their origin: ingestion, changed target/result settlement, explicit logical-time advance, watermark crossing, productive continuation and sparse retry. Preserve a reason set when several coalesce; separately count wake requests, actual refills and suppressed duplicate requests. |
| Revisit and progress | Within a bounded diagnostic sample, count repeat entity/work-slot visits and inter-visit/wrap intervals; distinguish still-occupied work from new revisions/lifetimes. Measure time from newly eligible demand to discovery and assignment where the fixture can establish eligibility. |
| Cost and capacity | Process user/system CPU and RSS; scan/refill durations; actor work; tasks and inputs; point-read calls/items; write batches, applied writes and commits. Record runnable versus blocked depth and resource limits so lack of preparation is not mistaken for lack of eligible work. |
| Publication tails | Exact per-change offer-to-publication latency, source type and unfinished observations; sample dependency-path IDs and phase timestamps for ingestion, discovery, preparation/claim, result application and settlement. |
| Slow storage | Timestamp writer queue entry/start/end and native transaction/commit start/end, with batch IDs/items and lane identity. Separate executor wait, mutex wait and operation/commit spans. Link sampled write batches to the publication path when possible. |

Use fixed counters/histograms on the hot path and bounded diagnostic buffers;
do not retain an unbounded entity history or log every scan synchronously.
Start with diagnostic thresholds of 50 ms per commit and 200 ms per publication,
fixed before measurement. Retain context around slow events in a bounded buffer,
record buffer overflow/dropped-event counts, and report how much work was sampled.
An overflow or missing dependency link limits attribution. Timestamp overlap alone
does not prove a particular commit caused a publication delay. Never add
overlapping durations or describe mutex waits as CPU utilization.

Validate accounting with small deterministic fixtures: refill IDs group their
scans correctly; filter outcomes reconcile at each stage; installed inputs agree
with ready-queue accounting; wake causes can overlap without double-counting
refills. Use existing correctness checks for behavior preservation. Check bounded
buffer behavior without tests that merely repeat implementation details.

### B. Measure the unchanged implementation

1. Run formatting, strict all-target Clippy, the default suite, and both sustained
   and policy-probe example tests through `nix develop --command`. Build release
   before measurement; no concurrent builds, tests, profilers or load processes.
2. Run a two-second correctness smoke. Then run two matched 60s instrumentation
   on/off pairs, reversing order in the second pair. Keep the same optional
   SQLite timing setting in both; only the new observations differ. Report CPU,
   p95 and task/scan counts to expose observer effects. If instrumentation changes
   CPU or p95 by more than 5% in either direction, investigate with another pair
   before using detailed traces for attribution; reduce sampling if necessary.
   These screens cannot establish negligible overhead statistically.
3. Run the instrumented unchanged design for 300s at 150 offered changes/s:
   1024 chains, equal Price/Variant/Product counts, interleaved sequence/seed17,
   max-latency policy, ephemeral execution, four sequential workers, no injected
   callback delay, cap 32/1MiB, ready target 8/watermark 4 and existing sparse retry,
   actor 16/mailbox 128/ingress 64, generator capacity 4096, zero stability and logical
   time MAX. Keep native reads and existing byte limits. Verify 45000 changes,
   trace hash, final outputs/coverage and idle reopen. Record actual offers;
   concurrent ingestion need not apply them in ordinal order.
4. Review this observational run before implementing an optimization. Report
   productive/empty/filtered scan and refill fractions, reasons for repeated
   work, revisits, CPU/change and CPU/input, task size, commits, debt trajectories,
   p50/p95/p99/max publication latency and slow-event timelines. If the run is
   dominated by a storage stall or classification is incomplete, repeat the
   unchanged design; do not infer steady behavior from one successful drain.

No new load-rate, policy, worker-count, queue-size or storage-topology sweep is
part of this stage. Use a separate profiling run only if these observations do
not explain the CPU work; provision any profiler through `flake.nix` first.

### C. Conditional refill-coalescing experiment

Proceed only if stage B identifies repeated no-progress refills driven by
redundant wake requests that can be merged while preserving discovery progress.
If scans are mostly productive or required for cursor advance, retain behavior
and redirect investigation to the measured task/actor/read/write cost instead.

Compare current scheduling with one experimental change: coalesce redundant
pending refill requests. Preserve meaningful wake generations and immediate
follow-up when a wake arrives during discovery, watermark behavior, productive
continuation, cursor progress and the existing bounded sparse-repair interval.
Do not add a fill timer, lengthen sparse retry, change read/write batching or
bundle a cursor/fairness repair into this variant. If the proposed coalescing
cannot preserve those contracts, revise the experiment before implementation.

Before performance runs, add deterministic gated tests for idle arrival,
update-during-refill, a wake immediately before/after completion, multiple wakes
in flight, target propagation, result settlement freeing an occupied slot,
explicit logical-time eligibility changes, stale preparation, capacity release,
and shutdown/error handling. Preserve no-op wake suppression, bounded repair
while the queue is nonempty and the known bounded-visibility policy limits.
Re-run correctness/recovery gates; no timing assertion substitutes for a
lost-wake/progress test.

Screen current versus coalesced behavior for 60s at the fixed stage B workload.
Only if correctness passes and CPU/scans improve without a visible debt or
latency regression, run five paired 300s blocks with alternating order, fresh
backends, identical offered trace hashes and identical instrumentation. Record
all runs; failed or interrupted runs remain failures until explicitly diagnosed.
Uninstrumented confirmation is required if observer effects remain material.

### D. Acceptance and report

The primary improvement metric is process user+system CPU per acknowledged
change, with bootstrap/drain/reopen CPU identified separately where measurable;
also report whole-process CPU so phase attribution cannot hide costs. Target
at least 15% lower CPU with supporting reduction in redundant scans/refills.
Scan count alone is not sufficient. Report every pair and paired run-level
effects/spread; do not treat individual changes as independent trials. If the
paired uncertainty does not establish the 15% gate, call the result inconclusive.

Require zero drops/lost acknowledged work, complete ordinal/output/coverage
verification, bounded queues/memory, recovery gates and no sustained growth in
publication debt. No more than 10% p95 regression is allowed in the paired
run-level comparison. Report p99/max, unfinished age, sampled peak debt and
per-source tails separately. A repeated or unexplained tail/progress regression
blocks adoption even when p95 passes; maxima from a single pair are diagnostic,
not a statistical latency guarantee. Do not discard storage-stall runs merely
because they are unfavorable. If external contamination is demonstrated, report
the exclusion and replace the entire affected pair.

Write the final decision and measurement tables to one report under
`docs/benchmarks/`, linking it from the experiment index. Generate raw traces,
events, provenance and verification output only in fresh temporary directories;
verify before cleanup and commit only the final report plus reusable code/tests.
State whether H6 is supported, rejected or unresolved, whether H4 has a linked
tail explanation or only correlation, and which implementation is justified.
Any accepted scheduling change must also update the authoritative documents.
No capacity gain or global max-latency guarantee follows from this experiment.

## Starting evidence and questions

The [matched load runs](docs/benchmarks/sustained-mixed/policy-comparison/ephemeral-ready-comparison.md)
used 150 changes/s for 300 seconds, 1,024 product chains and four workers.
Both policies acknowledged all 45,000 changes without drops and verified final
outputs. With ephemeral execution, selected bulk validation and prefilling:

- Average/p95 publication latency was 110/207 ms for round robin and 98/188 ms
  for max latency, versus 3,255/7,303 ms and 1,329/2,355 ms previously.
- Point/bulk read requests fell 52%/40%; task-journal traffic disappeared.
- SQLite commits increased about 32%. Task sizes fell from roughly 10–11 inputs
  to 2.28, and assigned tasks/result calls increased to about 46,000.
- Background admission still ran almost continuously. Point reads averaged
  about 3.7 ms and result application about 25 ms, despite ideal fixture workers.

These are one run per policy with several features changed together. They show
lower latency at one offered rate, not isolated causality, lower CPU/energy use,
increased capacity or global fairness. We need to distinguish **hiding admission
waiting** from **reducing total work**, and determine whether smaller batches
are a cause or consequence of lower backlog.

## Hypotheses and falsifying evidence

| ID | Hypothesis | Supporting measurement | Evidence against it |
| --- | --- | --- | --- |
| H1 | Prefilling reduces worker starvation by overlapping admission and execution. | Less eligible-work starvation time and lower publication latency versus direct admission, with other features fixed. | Pulls are cheap but starvation/publication latency do not improve; preparation only shifts measured spans. |
| H2 | Selected validation and native bulk reads reduce read amplification and connection overhead. | Fewer read items per accepted change; native bulk reads reduce calls/waits versus portable fallback. | Reads move to another phase, retries offset savings, or connection overhead is negligible. |
| H3 | Task-journal barriers materially delayed cheap work. | Ephemeral execution improves latency and durability-call counts versus a matched journaled control. | Latency is unchanged when other admission/packing settings are matched. |
| H4 | SQLite connection contention and commit formation now dominate coordination. | Measured connection/writer waits; improved publication latency after reader separation or mutation-read batching. | SQL/device service or worker execution dominates instead; removing connection waits gives little benefit. |
| H5 | Smaller task/result batches explain increased commits and actor work. | Writes per commit and work per result call recover when combining already-ready results, without increased waiting. | Commit counts remain unchanged or only improve by introducing unacceptable latency. |
| H6 | Repeated discovery performs avoidable work. | Many scans produce no usable work; event-driven wakes reduce scans and cost without delaying arrivals/eligibility. | Scans are mostly productive, or fewer scans lose discovery progress or worsen latency. |
| H7 | Cancellation avoids obsolete computation at an acceptable preparation cost. | Hot-source updates reduce obsolete executions and publication debt; preparation churn stays bounded. | Persistent invalidation prevents progress or costs more than the computation it avoids. |
| H8 | Adaptive sizing can outperform a fixed target across changing worker rates. | Lower cost/starvation across rate changes than fixed controls, within latency and memory gates. | It merely grows to the maximum, oscillates, or increases age/cancellation without improving service. |
| H9 | Update sequence and backlog composition create policy-dependent waiting even with spare long-run capacity. | Identical traces/service budgets show lower old-demand age under age prioritization; the difference is absent in low-load controls. | Both policies have comparable visible-demand waiting, or discovery/eligibility/storage explains the delay. |

### Sequence and discovery controls before the next policy comparison

The [deterministic sequence probe](docs/benchmarks/policy-sequence/README.md)
validates H9's mechanism with unit-cost workers: an eight-item old burst plus
sub-capacity continuing arrivals gives maximum waits of 20 slots for round robin
and 12 for max latency. Low load gives one slot for both; overload leaves the
same capacity debt. This does not retrospectively explain the sustained runs.

It also finds a discovery limitation: continuously arriving greater keys can
hide old demand behind the cursor. Max latency then reaches 60 slots of waiting
at constant backlog depth two, versus six for a full-visibility FIFO reference.
Do not assume global age protection or classify every age increase as overload.

For future sustained pairs, treat sequence as an explicit factor: interleaved,
grouped/bursty, reversed and seeded block permutations with matched offer times,
marginal counts and worker/storage settings. Replay the same trace for both
policies and retain its hash/seed and per-entity version semantics. Include low
load, common pause/burst recovery below measured pipeline capacity, near-capacity
and overload controls. Compare fixed-key cyclic and growing-key traffic; record
discovery wrap/revisit intervals and globally oldest eligible fixture demand.
Separate logical demand age from original offer-to-publication age, visibility,
preparation/claim delay, and backend service. Use per-type/project tails and
dependency paths. Complete these observations before promoting a causal result.

## Phase 0: correctness and instrumentation gates

Run the existing checks before changing the harness, and again after relevant
implementation changes. Add deterministic tests for new failure boundaries;
do not substitute timing assertions for protocol tests.

```sh
nix develop --command cargo fmt --check
nix develop --command cargo clippy --all-targets -- -D warnings
nix develop --command cargo test
nix develop --command cargo test --example sustained
```

Preserve these invariants in every variant:

- Demand is durable before ingestion acknowledgement. Resolver targets and
  verified publication precede guarded source settlement; equality of coverage
  and latest change still leaves demand pending.
- Lifetime, revision, scope and configuration checks protect newer demand.
  Failed reads are errors, not absence. Partial or unknown writes are recomputed.
- Prepared, assigned, unreconciled and reserved inputs respect the 1,024-input
  cap. Actual ready/task byte budgets and mailbox bounds hold throughout runs.
- Only unassigned ephemeral inputs are invalidated. Preserve clean sibling
  identity/order; reject stale IDs; retain accepted operations after caller
  cancellation. A registered pending mutation blocks affected claims.
- No-op observations do not start refill loops. Wakes arriving during discovery
  survive its completion. Unrelated batches bypass blocked batches.
- Ephemeral execution has no task-journal calls. Checkpointed continuation is
  acknowledged only after target durability and its progress checkpoint.

Use gates/barriers for mutation-versus-claim, change-during-validation, conflicting
updates, malformed acknowledgements and shutdown races. Check reference cleanup
after repeated watch/mutation cycles and reopening with outstanding demand.

Add true process-termination tests for ephemeral execution at partial target
application, publication-before-source-CAS, and source-CAS-before-reply. Reopen
fresh task identities, reject old responses and verify convergence. The source
fixture and destination oracle must survive independently of the killed process;
in-memory fixtures cannot establish process-restart destination durability.
Retain checkpointed process recovery tests and add the acknowledged nonfinal-page
boundary. These tests do not qualify power loss or remote ownership.

Add the following instrumentation before causal experiments:

| Boundary | Required observations |
| --- | --- |
| Worker availability | Duration with a free worker and no runnable prepared task; distinguish no eligible demand, blocked sources, input/byte limits and admission/storage waiting. Count empty pulls separately. |
| Ready queue | Time-weighted runnable/blocked depth; preparation-to-claim age; per-cycle refill start/end and threshold crossings; task/input/byte distributions; cancellation and stale-install counters. |
| Discovery | Scans/rows by cause, eligible candidates, occupied/ineligible skips, validation items, stale/missing replacements, useful inputs produced; empty versus productive refill spans. |
| Mutation phases | Read items/calls for ingestion, target propagation and reconciliation separately; CAS attempts/conflicts/unknowns, retry counts and deferred results. |
| SQLite | Blocking-executor queue wait, connection-lock wait, SQL execution and commit-call duration; writer queue residence and batch formation. Commit duration includes filesystem effects unless separately instrumented. |
| Actor and process | Synchronous transitions by command, snapshot/clone work, process user/system CPU, RSS high-water mark and allocation profiling in separate diagnostic runs. |
| Publication path | Per-change latency by source/project/type, unfinished observations, original-demand age and phase correlation for sampled traces. |

Avoid adding overlapping backend/actor durations or treating them as CPU/device
utilization. Do not compare the old selection span with a queue pull as though
both include preparation. Check instrumented versus minimal-instrumentation
controls; keep profiling off during primary latency runs. Add required developer
profiling dependencies to `flake.nix` rather than relying on global installations.

## Phase 1: establish a repeatable current baseline

Use a release build, fresh backend per run, complete bootstrap outside measurement,
and the same source sequence in each paired block. Start with the saved workload:

| Setting | Baseline |
| --- | --- |
| Offered load / measured duration | 150 changes/s / 300 s, plus complete drain |
| Fixture | 1,024 chains; equal Price/Variant/Product updates |
| Workers / callbacks | Four task workers; sequential inputs; no injected delay |
| Task limits | 32 inputs / 1 MiB |
| Queue | Target 8, watermark 4; default byte budget and sparse retry |
| Actor / ingress | 16 operations; 128 entries per mailbox; 64 ingress jobs |
| Generator | Bounded queue of 4,096; original open-loop offer times |
| Eligibility / storage | Zero refresh stability, logical time MAX; SQLite WAL/FULL |

Run five paired blocks per policy comparison, alternating which policy starts
each block. Use a reproducible seed for any randomized order/workload and record
it. Report each run, medians and spread; do not pool changes from five runs as
225,000 independent experimental repetitions. Estimate uncertainty from paired
run-level effects. Increase repetitions if variation obscures the effect.

Current reproduction entry points are:

Historical reproduction commands using removed experiment artifacts were retired.


The existing script always runs round robin first. Alternating order requires
calling `run-stage.sh` separately in the chosen order, or extending that script
to record an explicit order. Never reuse an existing artifact directory.

## Phase 2: isolate the contributions

Create a benchmark-only harness with explicit, recorded switches. The current
sustained example does **not** expose all these controls. Preserve production
defaults, bounds and correctness checks in experimental variants.

The [contribution-screen harness](docs/benchmarks/contribution-screens/report.md)
now exposes ready/direct admission, ephemeral/checkpointed execution and
native/portable reads, plus explicit interleaved/grouped/seeded-permuted traces.
Trace generation preserves the exact update multiset, including partial cycles;
each variant in a sequence must match its trace hash. These controls do not yet
include full-window validation or disabled source invalidation. The added free
driver-task-slot wait includes idle/no-demand time and does not close the
eligible-starvation observation gate. Short screens are not promoted causal or
capacity claims while relevant observations and repeatability remain incomplete.

| Comparison | Hold fixed | Purpose |
| --- | --- | --- |
| Ephemeral direct admission vs ready queue | Selected native bulk validation, task limits, workers, policy and storage | Isolate overlap/prefilling, H1. `BatchRunOptions.ready_queue=None` already provides a driver control; add equivalent sustained coverage. |
| Full-window vs selected validation | Ephemeral mode, native reads, direct/queued setting | Measure avoided validation work, H2; full-window control needs a benchmark implementation. |
| Portable `multi_get` fallback vs native SQLite | Same selected keys and all other settings | Isolate connection/executor amortization; report response splitting and retries. |
| Ephemeral vs checkpointed direct execution | Same selection, packing and workload | Assess H3. Current queue is ephemeral-only; comparing queued ephemeral with direct checkpointed would confound queueing. |
| Invalidation enabled vs disabled | Same ephemeral queue and storage | Assess H7 under skew; disabled control still preserves newer demand through existing revision/coverage rules. It needs an experimental switch. |

The current checkpointed mode preserves continuations; the historical journaled
mode did not. Do not relabel historical data as this checkpointed control. Begin
with the final-page fixture for a closer comparison, then add paginated work and
report progress-journal traffic separately. Add a limited factorial experiment
only if individual effects show interaction; do not assume savings add together.

## Phase 3: locate the remaining bottleneck

The user-requested [dedicated read/write/scan architecture](docs/benchmarks/read-lanes/load-comparison.md)
is now implemented, with independent external point-read/CAS queues and an
unbatched scan connection. This replaces the planned reader-pool shape with
exactly one serialized connection per role. Shared connection and direct-read
controls were removed after the comparison. Eight verified smoke/screen runs qualify protocol
behavior, not a general performance/capacity claim. The 60s screen separated
the topology change from read combining; repeated promoted comparisons and
remaining phase/writer observations are still required.

Screen variants for 60 seconds at fixed load, inspect correctness and trends, and
promote promising variants to five paired 300-second runs against their control.
Screening results are not stable-capacity claims.

1. **Storage contention:** connection separation and external point-read batching
   are accepted and fixed. Follow the next experiment above to link writer
   queueing/commit events to publication tails; do not reopen the retired shared
   connection/reader-pool comparison. Keep WAL/FULL and per-record CAS unchanged.
2. **Write formation:** combine already-ready results across tasks, preserving
   per-input ordering and independent outcomes. Start without a collection timer.
   Record successful writes/commit, attempted items/native batch, result waiting
   and actor operations/change. Test any deliberate collection delay as a separate
   latency/cost experiment, never an unreported batching change.
3. **Discovery:** execute the H6 measurement and conditional coalescing plan above
   first. Existing discovery already combines wakes and bounded sparse repair;
   do not assume it is pure polling. Defer retry-interval sweeps until measured
   wake causes/productivity justify them, keeping logical eligibility separate.
   Never stop repair discovery merely because a queue is nonempty.
4. **Queue and packing:** sweep targets 2/4/8/16/32 with half-target watermark at
   fixed task cap 32; then sweep input caps 1/8/32/128 for selected targets. Keep
   byte limits fixed and report when they prevent reaching the target. Do not
   introduce a batch-fill delay. Test operation budgets 1/4/16 separately.
5. **Actor overhead:** profile command handling, source checks, snapshots and
   serialization only after backend attribution. Optimize measured hot paths;
   repeat at larger ready sets and routing metadata sizes to expose cloning costs.

Use memory storage as a diagnostic upper-bound/control for storage waiting,
never as a durability-equivalent replacement for the file-backed result.

## Phase 4: workload diversity, fairness and capacity

Introduce one dimension at a time, then combine the most stressful cases:

- Rates 50/100/150/200/300 changes/s, refining around the first failing point.
  Use bounded open-loop ingress so slow acknowledgement cannot hide offered load.
- Uniform traffic versus a reproducible skew, including 80% of updates targeting
  1% of entities and a continuously updated single source. Measure useful service
  and oldest demand age, not just cancellation counts. Detect hot-source starvation.
- Multiple projects and work types: equal load, one dominant project, cold work
  beside continuous hot work. Preserve exact policy regressions; report service
  distribution and age per project/type rather than assuming equal allocation.
- Different worker costs and worker counts: deterministic 0/5/20 ms callbacks,
  variable delays, occasional slow tasks and workers joining/leaving. The current
  sustained harness fixes four workers and zero injected delay; these require
  harness extensions, not existing environment flags.
- Small and large metadata, fan-out and multiple pages, sparse demand, bursts,
  positive stability periods, delayed/out-of-order events and saturated queues.

Measure publication and acknowledgement rates, generator/ingress backlog slopes,
publication debt/age, memory bounds and tail drain together. Low ingress backlog
alone is not stability. Repeat candidate boundary points; qualify them for at
least 15 minutes after shorter screens. Reject points with sustained growing
debt or hidden dropped/unfinished changes. State the tested range rather than
claiming an exact maximum from a few rates.

## Phase 5: adaptive queue sizing, only after fixed-target evidence

Implement the [documented controller proposal](docs/ready-queue.md#further-optimization-adaptive-sizing-not-implemented)
only if no fixed target meets the varied workloads efficiently. It needs safe
owner-serialized live resizing and the Phase 0 observations; repeated calls to
the existing quiescent-only configuration API are insufficient.

Compare adaptation with target 8 and the best fixed targets from Phase 3 on
identical changing-rate traces. Include sudden worker-speed/count changes, long
idle intervals, demand-limited and byte/input-limited periods, invalidation-heavy
traffic and storage stalls. Require min/max clamps, tolerance, consecutive-sample
thresholds, cooldown and conservative downscaling. Validate resize during refill,
shrink without discarding valid work, and conservative controller reset on restart.
Distinguish worker consumption from invalidation/blocking. A larger buffer cannot
repair an admission service rate below consumption.

## Acceptance, interpretation and experiment decisions

Correctness gates are absolute: verified final outputs and coverage, no lost
acknowledged work, zero duplicate ordinal observations, explicit accounting for
drops/unfinished changes, bounded resources and valid recovery in the selected
execution mode. A variant failing these is not a performance improvement.

Before each promoted experiment, choose its primary hypothesis and metric.
Provisional engineering gates are at least 15% improvement in that cost or
starvation metric, with no more than 10% regression in p95 publication latency
at matched load and no growing debt. These are experimental decision thresholds,
not production promises; agree any stricter latency budget before measurement.
Report paired uncertainty and all secondary regressions. If results are noisy or
cross the gates, collect more evidence rather than selecting a favorable run.
For a claimed capacity gain, require repeatable stable service at a higher offered
rate while retaining the correctness and latency gates.

Normalize costs by accepted source change as well as completed input: coalescing
can change input counts. Report read **calls and items**, scan rows separately,
CAS attempts/applied writes/commits, task journal records/syncs, actor busy time,
CPU and memory. Cancellation ratios must include stale preparation rejected
before insertion; blocked time must not be mistaken for empty inventory.
Retain per-source/project tails so an overall mean cannot conceal starvation.

## Artifact and execution discipline

- Build through `nix develop --command`, then run benchmarks without concurrent
  builds, tests or profilers. Record revision, dirty-tree status, source/executable
  hashes, exact options, seeds, hardware, kernel, filesystem and run order.
- Keep bootstrap, arrivals, drain and reopen phases separate. Snapshot cumulative
  counters at boundaries. Use original offer time for publication latency and
  account for every offered ordinal, including drops and unfinished observations.
- Verify raw per-change statistics with the existing
  verifier (historical artifact removed), extending
  it explicitly when new workload types or incomplete overload runs require it.
  A successful drain cannot by itself qualify steady-state service.
- Generate summaries, independent verification, provenance, raw observations and
  diagnostics in a temporary artifact directory. After verification, maintain
  only the final written report and reusable harnesses in `docs/benchmarks/`;
  transient results are not committed. Do not rewrite historical measurements
  to match new protocols.
- For each phase, publish a short decision: hypothesis supported/rejected/unclear,
  measured tradeoffs, next experiment and whether an implementation is justified.
  Consolidate accepted protocol changes into `docs/`; this file remains a test
  roadmap.

## Execution log

- 2026-11-13: Reviewed against the execution-mode contracts and current tests.
  The acknowledged checkpointed nonfinal-page process boundary already exists;
  retain it rather than duplicating it. Completed the initial formatting, strict
  all-target Clippy, default test suite and sustained-example test gates.
- Added ephemeral process termination at a committed target prefix, verified
  publication before source settlement, and source settlement before reply.
  Source facts are supplied from a parent-owned file and destination outputs
  survive the child process. Recovery checks fresh identities, stale response
  rejection, final content/coverage and idle reopen. See
  [validation](docs/validation.md) for scope and remaining work.
- Phase 0 audit is recorded in
  [instrumentation coverage](docs/benchmarks/test-plan-baseline/report.md#historical-instrumentation-audit).
  Added optional SQLite executor/mutex/operation/commit spans and pinned GNU time
  for process CPU/RSS; outcome-preservation tests and all required checks passed.
- Executed four 60-second instrumentation screens, five uncontaminated alternating
  300-second policy pairs, and two further 60-second diagnostic runs. After a
  server restart, the original benchmark survived while its runner was lost.
  Recovery initially missed it and caused about 68s of overlap with a replacement.
  Both affected pairs were excluded; a final serial pair completed the
  five-pair analysis after a host-visible process check.
- [Baseline decision and artifacts](docs/benchmarks/test-plan-baseline/report.md):
  all fourteen completed 300-second runs and six screens passed correctness.
  The ten selected runs verified 450000 changes. Round-robin p95 ranged from
  204ms to 6.10s; repeatability failed. No policy/default or causal optimization
  is justified. Complete the remaining phase/starvation observations and diagnose
  service variation before promoting variants or extending the causal campaign.
- Continued with [Phase 2 contribution screens](docs/benchmarks/contribution-screens/report.md):
  added benchmark-only direct/queued, ephemeral/checkpointed and native/portable
  controls, exact trace-preserving sequence permutations, source-label tests,
  unassigned driver-slot wait and an inherited process lock. All twelve smoke
  runs and sixteen 60s screens passed independent verification (123600 changes).
  Direct admission had lower p95 in these cells; native bulk amortized calls but
  had mixed latency; checkpointed execution retained substantial journal cost.
  Smaller queued tasks increased result/actor work without a comparable commit
  increase. No new default, capacity or promoted improvement claim follows.
  Full-window validation, invalidation-off and remaining phase/visibility/writer
  observations still precede later causal trials and implementation decisions.
- At user request, implemented dedicated write/point-read/scan file connections
  plus an independent bounded point-read combiner; memory keeps its one private
  database connection. Full correctness/recovery gates and eight matched smoke/
  screening runs passed (37200 changes). Shared/off p95 was 179ms versus about
  49ms in both separated cells; adding read combining saved about 8% of native
  read calls without an added latency benefit in that screen. Separated cells
  made about 9% more applied-write commits. Per-lane timings remain available;
  the final written comparison is in the
  [lane report](docs/benchmarks/read-lanes/load-comparison.md).
- Ran a subsequent [five-minute matched pair](docs/benchmarks/read-lanes/load-comparison.md)
  at 150/s, current separated/on first and fresh shared/off second. All 90000
  changes independently verified. p95 fell 181→48ms; maximum rose 290→1236ms,
  process CPU increased 39%, applied-write commits 9% and discovery scans 10.23 times.
  Typical latency agrees with the earlier screen, but transient debt and cost
  prevent a general tail/efficiency claim. Prioritize H6 productivity/wake-cause
  observations and tail-event attribution; no higher capacity was tested.
- Accepted the separated file connections and independent point-read combiner
  as the standard storage design. Removed temporary shared/direct-read APIs and
  benchmark switches; the live lane runner measures separated/on only. Historical
  reports record the comparison measurements. No separate
  test connector was introduced. After consolidation, the full default suite,
  six sustained-example tests, three policy-probe tests, formatting and strict
  all-target Clippy passed again.
- At user request, removed transient generated results, logs, source snapshots
  and intermediate summaries from the new campaigns. Retained final written
  reports, authoritative design documentation and reusable test harnesses.
