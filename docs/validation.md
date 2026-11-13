# Current validation and measured limits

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
verified 45,000 changes per policy, zero drops and zero final output debt. Raw
observations and summaries are retained; temporary backend databases, journals
and duplicate stdout were removed after verification. Historical measurements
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
[fairness probe](benchmarks/sustained-mixed/fairness-probe.json) reproduces this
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

```sh
nix develop --command cargo build --release --example sustained
nix develop --command bash docs/benchmarks/sustained-mixed/run-stage.sh 150 300 /tmp/ripple-sustained-new
nix develop --command cargo run --release --example plot_sustained -- /tmp/ripple-sustained-new/samples.jsonl /tmp/ripple-sustained-new/timeline.svg
nix develop --command cargo run --release --example admission_fairness_probe
```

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
of the new four-worker task model. Their tables and raw data are preserved.

[Historical validation](validation-history.md) retains the earlier scale runs,
indexed-journal concurrency sweep, and explicitly nonisolated initial smoke
samples. Test totals of 38/87/101/116 refer to those implementation stages; the
current regular total is 128. Snapshot/GC, checkpoint promotion, remote claims,
dynamic lifecycle, reassignment and destination deletion ordering still need
separate implementation and qualification.
