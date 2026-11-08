# Prototype validation record

Validation was performed on 2026-11-08 using the repository's pinned Nix shell,
Cargo 1.99.0, and rustc 1.99.0. No flake inputs were updated.

The current explicit-batching revision passes **87 tests**, formatting, and
strict all-target Clippy. See the [batching comparison](benchmarks/batching-results.md)
for fresh matched controls, native write counters, and the approximately 8×
durable-profile speedup at sixteen workers. The initial scale result and earlier
concurrency/smoke timings below describe prior revisions.

## Reproduce the checks

```sh
nix develop --command cargo fmt --check
nix develop --command cargo test --all-targets
nix develop --command cargo clippy --all-targets -- -D warnings
nix develop --command env RIPPLE_SCALE_ENTITIES=2000 cargo test --release --test end_to_end scale_commerce -- --ignored --exact
nix develop --command env RIPPLE_BENCH_ENTITIES=64 RIPPLE_BENCH_REPETITIONS=2 RIPPLE_BENCH_PARALLELISM=1,2,4,8,16 RIPPLE_BENCH_WORKER_MS=10 RIPPLE_BENCH_OUTPUT=/tmp/coordination-concurrency.jsonl cargo bench --bench backends
nix develop --command cargo run --release --example summarize_benchmark -- /tmp/coordination-concurrency.jsonl
nix develop --command cargo run --example commerce -- /tmp/ripple-commerce-example 3
```

The default suite covers these independent boundaries:

| Suite | Evidence |
| --- | --- |
| Storage | Atomic create/CAS conflicts, lifetime-safe deletion/recreation, configuration conflicts, pending-index maintenance on every transition, sparse histories, indexed query plans, transactional schema migration/rollback, and file reopen |
| Journal | Stable-ID deduplication, exclusive locking, concurrent ordered append, torn-tail repair, complete corruption rejection, bounded paginated reads, disk-index cache/spill, old-history corruption checks, and subprocess exit/reopen |
| Engine | Frozen revisions, additive routing evidence, database/journal pairing, invalid history rejection across replay pages, no use of whole-history collection or all-record scheduling scans, lost append acknowledgement, and cancelled append recovery |
| Fault injection | Partial final/nonfinal page writes preserve the cursor and source obligation; retry converges through both downstream branches |
| End to end | Independent commerce output oracle on both backend profiles; out-of-order duplicates; strict/current coverage; scheduling latency; relevance; equal-time routing; recreation; delayed answers; project isolation; finite type cycles; and 129-product paginated Category fan-out |
| Process recovery | Separate-process termination without destructors after ingestion, creation, a committed page, output publication, journal completion, and entity reconciliation; durable output oracle and a second idle reopen |
| Parallelism | Identical output content at concurrency 1/2/8, barrier-proven callback overlap, one invocation per paginated task, worker cancellation/draining/retry, invalid limits, histogram consistency, and result backlog under delayed coordination |
| Batching | Native ordered partial CAS outcomes and pending-index durability; one-sync journal groups; mixed same-entity mutations; deferred results reused without worker reruns; bounded count/bytes; first/later journal-chunk cancellation; capacity accounting and healthy-peer progress under persistent conflicts |

The scale test has a configurable 10,000-product default. The execution requested
for this validation record uses **2,000 products**, **6,000 source entities**, and
**4,000 expected output documents**, with 4,000 shuffled original/older-duplicate
input events. A recorded run does not qualify larger workloads automatically.

The initial prototype passed 38 regular tests, formatting, and strict Clippy.
Its 2,000-product release scale test passed in 173.94 seconds and verified all
4,000 output documents and their coverage. The three-product runnable example
also completed with six fixture documents. The default 10,000-product workload
was not run during this validation. This result predates the pending index,
incremental journal recovery, and concurrent scenario driver; it is not a load
measurement of the current revision.

## Earlier isolated concurrency sweep

The pre-batching indexed-journal revision ran 64 products at worker capacities 1, 2, 4, 8, and 16,
with two repetitions for each backend. Every run started with fresh state and
verified 128 output documents against the source-fact oracle. Each run executed
256 tasks, retained 192 coordination records, and produced 769 journal entries.
Workers received a simulated 10 ms source/API delay outside fixture locks; their
observed elapsed execution time averaged approximately 11 ms.

Tests and the scale test did not run concurrently with this sweep. Raw JSON
reports are in [coordination-concurrency.jsonl](benchmarks/coordination-concurrency.jsonl);
the [generated comparison table](benchmarks/coordination-concurrency.md) reports
medians across the two repetitions.
The [illustrated explanation](benchmarks/interpretation.md) walks through the
throughput plateau, result waiting, and the zero-delay control with a standalone
[four-panel chart](benchmarks/coordination-explained.svg).

| Profile | Workers | Median drain (s) | Median coordinator occupancy | Mean result wait (ms) | Result wait p95 bound (ms) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite file / file journal | 1 | 8.794 | 67.3% | 0.076 | 0.115 | 1.00 |
| SQLite file / file journal | 2 | 5.257 | 99.7% | 7.492 | 13.107 | 1.67 |
| SQLite file / file journal | 4 | 5.282 | 99.7% | 44.544 | 62.915 | 1.66 |
| SQLite file / file journal | 8 | 5.248 | 99.7% | 116.441 | 150.995 | 1.68 |
| SQLite file / file journal | 16 | 5.268 | 99.8% | 262.920 | 335.544 | 1.67 |
| SQLite memory / memory journal | 1 | 3.893 | 26.1% | 0.077 | 0.106 | 1.00 |
| SQLite memory / memory journal | 16 | 0.337 | 94.5% | 8.285 | 25.166 | 11.56 |

Mean and p95 columns are medians of the corresponding per-run summaries, not
percentiles pooled across repetitions. Histogram percentiles are bucket upper
bounds. Coordinator occupancy includes awaited backend I/O and is not CPU usage.
Overlapping worker durations and coordinator durations must not be added together.

The durable profile saturates its serialized coordinator around two workers in
this workload: increasing capacity to sixteen leaves throughput near 49 tasks/s
while completed results wait longer. Worker execution stays near 11 ms; serialized
result application averages about 13 ms at capacities 2–16. This locates the
limit in coordination and its backend waits, rather than worker computation.
Per-operation disk profiling is still needed to split journal synchronization,
SQLite commit time, and other storage cost.

A separate zero-delay control used the same 64 products at capacities 1, 4, and
16, once per backend, with no other test workload running. The durable profile
took 5.241, 5.237, and 5.237 seconds respectively (about 49 tasks/s), despite
worker calls averaging only 0.016–0.021 ms. This independently confirms that
removing source/API latency does not raise its current coordination ceiling.
The memory profile took 0.293–0.306 seconds, with admission/discovery representing
most coordinator time. See [raw control reports](benchmarks/coordination-zero-delay.jsonl)
and the [control table](benchmarks/coordination-zero-delay.md).

```sh
nix develop --command env RIPPLE_BENCH_ENTITIES=64 RIPPLE_BENCH_REPETITIONS=1 RIPPLE_BENCH_PARALLELISM=1,4,16 RIPPLE_BENCH_WORKER_MS=0 RIPPLE_BENCH_OUTPUT=/tmp/coordination-zero-delay.jsonl cargo bench --bench backends
nix develop --command cargo run --release --example summarize_benchmark -- /tmp/coordination-zero-delay.jsonl
```

Admission/discovery is also material: the driver polls admission after each
accepted result, and pending discovery still encounters in-flight records whose
demand cannot clear until completion. The result buffer and histograms remain
bounded, but candidate revalidation and in-flight checks cost coordinator time.
Batching independent durable transitions and reducing repeated in-flight
candidate work are the next implementation candidates; neither is applied here.

These are bounded preload-and-drain workloads, not continuous-arrival or soak
tests. They do not establish service latency under steady input, performance with
large historical indices, or production capacity.

## Initial prototype smoke samples (historical)

The benchmark was exercised with 128 products, 384 coordination records, 256
outputs, 512 tasks, and 1,537 retained journal entries per backend and repetition.
Each run checked the output count; the correctness suite separately checks every
output's content. The benchmark also successfully reopened and replayed the file
profile.

| Profile | Repetition | Setup + ingestion + execution (s) | Engine replay (s) | File reopen + replay + idle check (s) |
| --- | ---: | ---: | ---: | ---: |
| SQLite memory / memory journal | 0 | 0.0959 | 0.00395 | — |
| SQLite file / file journal | 0 | 16.6429 | 0.00615 | 0.03546 |
| SQLite memory / memory journal | 1 | 0.0886 | 0.00376 | — |
| SQLite file / file journal | 1 | 16.4923 | 0.00589 | 0.03655 |

These are smoke measurements from this development environment. The release
scale test overlapped the benchmark, so the samples must not be used as an
isolated performance baseline or a capacity estimate. Run larger repeated samples
without competing I/O on the target deployment filesystem before comparing
backend throughput. Memory and file profiles have different durability promises.

Process-exit testing does not simulate power loss. Claims, promotion, bootstrap,
lifecycle migration, snapshot/GC safety, distributed ownership, and destination
deletion ordering remain outside the implemented qualification scope. See the
[prototype guide](prototype.md) and [decision log](prototype-decisions.md).
