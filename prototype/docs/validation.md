# Current validation and measured limits

Experiment retention now keeps final written reports only under `docs/benchmarks/`;
raw data, intermediate summaries, generated figures, manifests and one-off
scripts have been removed across historical and recent campaigns. Correctness
test source and engine/benchmark implementations remain. Latest refill timing
found 46.14 elapsed seconds in no-installation refills, including 35.47 seconds
in scan calls; this is not a CPU-saving estimate. Caching/scan suppression remain
proposals requiring many-project fairness and progress tests, not implemented changes.

The [corrected-worker load rerun](benchmarks/discovery-productivity/worker-protocol-rerun.md)
verified 81000 changes across four 60s observation screens and a 300s sustained
run. Observation CPU/p95 effects stayed below 5%. The five-minute run verified
45000 changes and 105000 inputs, zero drops, final outputs and idle reopen;
p95/p99/max was 46.465/60.136/104.410ms and arrival CPU196.25s. Repeated occupied
discovery remains visible; no threshold tails were reproduced. This is a fresh
descriptive point, not a paired effect estimate against the earlier harness.

The [worker protocol](worker-protocol.md) now supplies explicit assignments with
resume cursors and bounded coordinator-owned result receipts. The sustained,
four-worker batch and legacy singleton drivers no longer inspect live-ID
snapshots, execution records or coordinator cursors to choose callbacks, retries
or completion. Separate observer/supervisor snapshots remain. Eight new protocol
tests cover serialized messages, deferred settlement elsewhere, lost result and
assignment replies, strict unknown/reused identities, checkpoint/ephemeral resume,
shutdown/reopen and receipt-capacity backpressure. The full default suite,
both example suites, formatting and strict all-target Clippy passed. Five serial
release smokes verified 1500 changes and 3500 completed inputs with no drops,
correct outputs/coverage and idle reopen: ready queue with/without observations,
one-operation ready queue, direct ephemeral and direct checkpointed. These are
correctness checks, not performance comparisons. Earlier timing reports used
the preceding driver protocol and require a fresh baseline before new claims.

The [discovery-productivity experiment](benchmarks/discovery-productivity/report.md)
added opt-in bounded observations without changing scheduling or storage. The
default correctness/recovery suite, six sustained-example tests, three policy
probe tests, formatting and strict all-target Clippy passed. Deterministic
accounting fixtures cover scan/refill grouping, filter partitions, stale
validation, installed inputs, overlapping wakes and diagnostic count/byte bounds.
Two alternating 60-second instrumentation pairs stayed within the predeclared
5% CPU/p95 screen; a subsequent 300-second run independently verified all 45000
changes, 105000 completed inputs and idle reopen. Across all six processes,
81300 changes verified with zero drops. Arrival CPU was 196.15 s; publication
p95/max was 46.16/115.38 ms. About 65.5% of completed refills installed no inputs,
and 88.8% of discovered slots were occupied. Neither safe redundancy nor a 15%
CPU improvement was established, so H6 and the refill-coalescing gate remain
unresolved. No commit reached 50 ms or publication 200 ms; historical tail
outliers were not reproduced and H4 has no linked tail explanation. Current
scheduling/storage remain unchanged; raw artifacts were verified before cleanup.

File SQLite now has dedicated serialized write, point-read and scan connections,
with independent external point-read/CAS combiners and unbatched scans. The
[lane/read-batching contracts](batching.md#storage-batches) preserve per-record CAS,
committed authoritative reads, caller-specific response limits and error routing.
New deterministic tests cover merged read routing/cancellation, error and malformed
response isolation, large scalar/bulk budgets, shutdown draining, and reads/scans
during a gated uncommitted writer transaction. The default suite, both example
suites, formatting and strict Clippy passed. Recovery matrices are serialized to
avoid helper-fork file-descriptor interference during journal reopen. Historical
measurements below retain their original shared-connection implementation.
The temporary shared-connection/direct-read comparison APIs and environment
switches have been removed. File connections are always separated, and
`BatchedStore` always enables independent read and write combiners. The original
experiment controls are no longer available in the current implementation.
Only final written reports are kept for this campaign;
transient raw results and source snapshots were removed after verification.

A [fresh five-minute matched pair](benchmarks/read-lanes/load-comparison.md)
verified 45000 changes per configuration at 150/s. Separated/on p95 was 48ms
versus 181ms for shared/off, consistent with the earlier short screens. Maximum
latency worsened to 1.24s versus 290ms; process CPU rose 39%, applied-write
commits 9% and discovery scans 10.23 times. This qualifies neither a higher
sustainable rate nor a tail guarantee. Discovery productivity and tail-event
attribution remain measurement priorities.

The [sequence/backlog probe](benchmarks/policy-sequence/README.md) separately
isolates ordering with logical unit-cost service and memory storage. It confirms
sequence-dependent round-robin waiting under spare long-run capacity, while
exposing cases where bounded/forward discovery prevents max latency from seeing
globally old demand. It does not identify the cause of the historical sustained
slowdowns or qualify a production latency bound.

Phase 0 of the former `test-plan.md` roadmap (since removed) started on 2026-11-13. The
pre-change formatting, strict all-target Clippy, default tests and three
sustained-example tests passed through the pinned Nix shell.

The [process-recovery matrix](../tests/process_recovery.rs) now also terminates
ephemeral owners after a durable target prefix, after durable publication before
source settlement, and after source settlement before its acknowledgement.
Source facts are written by the parent outside the killed process; output files
are synced and ordered independently of coordinator memory. Reopen creates
fresh task identities, rejects old responses, verifies final output content and
coverage, and reaches idle again on a second reopen. Ephemeral cases leave the
task journal empty. Checkpointed boundaries, including an acknowledged nonfinal
page, remain covered. This qualifies process termination with surviving local
storage, not power loss, remote ownership or sustained-load performance.

The [instrumentation audit](benchmarks/test-plan-baseline/report.md#historical-instrumentation-audit)
records remaining causal-observation gaps. Optional SQLite executor/mutex/
operation/commit timing preserves backend outcomes; its regression test and the
full formatting, strict Clippy, default and sustained-example checks passed.

The [repeated baseline](benchmarks/test-plan-baseline/report.md) executed
five complete alternating policy pairs at 150 changes/s for 300s. Each of the
ten selected runs independently verified all 45000 changes, no drops and final
convergence. A server restart left the original benchmark running; an initial recovery
check missed it and overlapped a replacement for about 68s. Both affected pairs
were excluded from the selected analysis. A final fresh serial pair completed
five uncontaminated pairs. All fourteen completed 300s runs passed correctness.
Selected publication p95 ranged from 204ms to 6.10s for round robin and 185ms to
190ms for max latency. Large arrival-time debt and time variation failed the
repeatability gate despite successful drains; the paired uncertainty crosses
zero. This does not qualify stable 150/s service or establish a reliable policy
improvement. Four instrumentation screens and two diagnostic
screens are summarized in the final baseline report. Later causal phases remain gated by this
decision and the outstanding observations; current defaults are unchanged.

The subsequent [Phase 2 contribution screens](benchmarks/contribution-screens/report.md)
added benchmark-only admission/execution/read controls with explicit matched
traces and an inherited process lock. Sixteen 60s screens plus twelve smoke runs
independently verified 123600 changes with no drops or final debt. Direct
ephemeral p95 was below queued ephemeral p95 in all screened cells; native bulk
reduced point/bulk read-call counts but had mixed latency, and checkpointed
execution added substantial journal traffic and delay. Smaller prepared tasks
increased result/actor operations without a comparable SQL commit increase.
These single-run screens do not close the remaining observation or repeatability
gates. Production defaults remain unchanged; full-window validation and disabled
invalidation controls are not implemented.

[Execution-mode tests](../tests/execution_modes.rs) now cover journal-free
ephemeral operation, demand rediscovery after partial propagation or failed
reconciliation, stale IDs, actor concurrency/deferred result retry, acknowledged
continuation recovery, invalid checkpoint transitions and append uncertainty.
Historical test counts and performance measurements below precede these modes.

[Source-invalidation tests](../tests/source_invalidation.rs) cover both policies,
clean sibling/identity/byte preservation, resolver revision and metadata refresh,
duplicate no-ops, assigned-work protection, pending write scopes and cancelled
callers, concurrent updates, failed reads, unknown commits, malformed write
acknowledgements, propagated target demand, and updates racing admission reads.
A tracker lifecycle unit test verifies retirement after the last cloned watch
and pending mutation scope. The ready-queue idle regression remains covered.

An earlier recorded implementation passed **128 regular tests**, `cargo fmt --check`,
and strict all-target Clippy in the pinned Nix development shell. Three explicit
scale/subprocess helpers remain ignored by the default run. These are the last
recorded historical checks, including scheduling-policy regressions; they do not
count the execution-mode, ready-queue and source-invalidation additions above.
Three additional tests in the sustained example validate publication-latency
accounting and exact percentile calculation. Performance evidence is separate below.

The current profile has multi-input `TaskBatch` envelopes, ephemeral or checkpointed
per-input execution, a bounded concurrent coordinator, automatic write combiners,
SQLite's pending-demand index, and index-free sequential file-journal recovery.
See [the documentation map](README.md) for contracts and usage.

## What is verified

The reviewed implementation passed the full default test suite, formatting and
strict all-target Clippy through the Nix development shell. The
[matched five-minute rerun](benchmarks/sustained-mixed/policy-comparison/ephemeral-ready-comparison.md)
verified 45,000 changes per policy, zero drops and zero final output debt. Final written reports are retained; raw observations, intermediate summaries,
backend databases, journals and duplicate stdout were removed after verification. Historical measurements
below retain their original execution protocols and timing boundaries.

| Area | Evidence |
| --- | --- |
| Storage | Authoritative reads, independent CAS outcomes, lifetime/version guards, partial successes, ambiguous commits, atomic pending-index updates, migration/rollback, sparse discovery and file reopen |
| Journal | Exclusive writer, bounded physical-byte-cursor reads, complete corruption rejection, incomplete-tail repair, append-prefix recovery, grouped syncs, no historical dedup/index requirement |
| Input protocol | Original bounds and frozen scopes, revision/lifetime protection, strict coverage, durable target merges before continuation, completion before reconciliation, cancellation and replay |
| Multi-input tasks | Compatible grouping, count/serialized-byte limits, sparse immediate dispatch, full-task lookahead, stable group/input identities, independent failures and pagination, recovery of only unfinished inputs, legacy singleton replay |
| Admission policies | Round-robin project/type traversal with two global cursors, continuation across calls and project boundaries, max outstanding-age selection and stable ties, future-time saturation, singleton/reopen policy changes, accepted cancellation preserving cursor state, both policies through sequential/concurrent commerce oracles on memory/file backends |
| Concurrent coordination | Disjoint owned operations overlap; same-input overlap is rejected; reservations protect admission and capacity; journal uncertainty fences globally; accepted requests survive reply cancellation; shutdown drains |
| Four-worker driver | Four task slots, sequential callbacks per task, no hidden entity concurrency, configurable task size, overlapping arrivals, correct outputs on memory/file profiles |
| Combiners | Independent CAS routing, FIFO boundaries for repeated entities, offset routing, bounded queues, accepted cancellation, permanent journal failure fence |
| Telemetry | Trait outcomes and offsets preserved, one native batch call counted once, conservative histogram interval deltas, scalar/read forwarding |
| End-to-end/recovery | Complete commerce content/coverage oracles, fan-out, out-of-order/duplicate events, source mutation, project isolation, process termination at durability boundaries |

The source/destination mocks differ by experiment. Process-recovery tests have
a durable test destination; fixture benchmark outputs and sustained-load source
versions remain in RAM. Do not extend an engine-state replay result into a claim
of durable destination recovery or power-loss safety.

## Latest measurements

The policy comparison measures the current configured policies with per-change
publication latency. The other two reports used the previous first-fit admission
policy and remain historical baselines.

| Experiment | Scope | What it establishes |
| --- | --- | --- |
| [Scheduling-policy comparison](benchmarks/sustained-mixed/policy-comparison/README.md) | One 300 s run per policy at 150 changes/s; 1024 product chains; four workers | Each acknowledged all 45,000 changes, zero drops, final source-version oracle and idle replay. Per-change publication average/p95: round robin 3.255/7.303 s; max latency 1.329/2.355 s. Exact raw-observation verification; single runs do not establish repeatability or a capacity boundary. |
| [Four-worker multi-input comparison](benchmarks/multi-input-four-workers/README.md) | 84 fresh runs; task caps 1/8/32/128; 64/256 products; four sequential workers, zero simulated delay | Actual task sizes grow with ready backlog. Entity CAS writes stay fixed while envelopes, commits and syncs amortize. At cap32/256 products, median drain is 0.875s sequential and 0.585s concurrent. |
| [Mixed-source sustained load](benchmarks/sustained-mixed/README.md) | Calibration at 50–3200 offered changes/s; longer boundary stages; 300s at 150/s; 1024 product chains | 45,000 changes, 15,000 at each source level, zero drops, bounded observed debt, 0.386s tail drain, final version oracle and idle replay. 150/s is the highest tested qualifying point; 200/s failed publication stability. |

The sustained run also found a real selection-fairness defect: replenished Price
work can starve Product/Variant work. Publication's oldest-dirty age peaked at
32 seconds in the qualifying run. Thus throughput qualification is **not a
latency SLO** or proof of fair admission. The deterministic
fairness probe (historical artifact removed) reproduces this
without saturated storage. It describes the previous first-fit selector.
The [configurable policies](scheduling.md) now replace that selector; deterministic
regressions cover both choices. The subsequent policy comparison measures one
sustained point for each, without a broader capacity search.

Candidate revalidation accounted for about 69% of point-read calls. Native
SQLite write calls occupied about 84% of the arrival interval, task selection
249 of 300 seconds, and journal appends about 35%. Those layers overlap and
include waits. The actor's short state transitions used about 1.6% of wall time.
These are caller-interval measurements, not additive CPU or fsync-only times.
See the sustained report for counters, mean/percentile definitions and caveats.

The profile does not establish an exact universal maximum, production capacity,
real API latency, payload/skew tolerance, or fairness under arbitrary traffic.

## Reproduce checks and experiments

Run developer commands from the repository root through the pinned shell:

```sh
nix develop --command cargo fmt --check
nix develop --command cargo test --all-targets
nix develop --command cargo clippy --all-targets -- -D warnings
```

The fixed-worker task benchmark is the relevant entry point for the current
multi-input protocol. Explicit filters avoid its broader default matrix:

```sh
nix develop --command env RIPPLE_TASK_BENCH_BACKENDS=file RIPPLE_TASK_BENCH_BACKLOGS=64 RIPPLE_TASK_BENCH_INPUTS=1,32 RIPPLE_TASK_BENCH_MODES=sequential,concurrent:4 RIPPLE_TASK_BENCH_REPETITIONS=1 cargo bench --bench task_batches
```

For the sustained run, build first and use a fresh artifact directory. The
benchmark bootstraps all views before measurement and verifies final state after
arrivals stop. The directory must not contain an earlier backend.

Historical reproduction commands using removed experiment artifacts were retired.


The executable fairness probe now checks both configured policies and requires
Product admission while Price replenishes. Its saved historical JSON trace
continues to document the old first-fit defect. Run the scripts linked in each
report to reproduce a full matrix with its fixed settings and source checksums;
fresh runs use the current policy and must not overwrite historical artifacts.

## Earlier evidence and scope corrections

The earlier single-input experiments remain available in the
[experiment index](benchmarks/README.md). They tested result/application/write
batching and several worker counts, rather than multi-entity tasks. Their
concurrency regressions and crossover thresholds must not be presented as limits
of the new four-worker task model. Their final tables are preserved; raw artifacts were removed.

[Historical validation](validation-history.md) retains the earlier scale runs,
indexed-journal concurrency sweep, and explicitly nonisolated initial smoke
samples. Test totals of 38/87/101/116 refer to those implementation stages; the
current regular total is 128. Snapshot/GC, checkpoint promotion, remote claims,
dynamic lifecycle, reassignment and destination deletion ordering still need
separate implementation and qualification.
