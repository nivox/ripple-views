# Explicit batching: sequential coordinator comparison

> Historical experiment: this report measures an earlier singleton-task revision.
> Its timings and conclusions apply to that revision and workload. See the
> [experiment index](README.md), [current multi-input comparison](multi-input-four-workers/README.md),
> and [sustained mixed-load report](sustained-mixed/README.md) for later evidence.

This historical experiment implemented storage and journal batching while retaining one
serialized coordinator. A concurrent owner, concurrent ingestion, and automatic
CAS writer queues were reserved for the subsequent experiment and are now implemented; see [concurrency](../concurrency.md).

## Compared implementations

1. The original indexed-journal measurements remain in
   [coordination-concurrency.jsonl](coordination-concurrency.jsonl) and
   [coordination-zero-delay.jsonl](coordination-zero-delay.jsonl). They are
   historical and have not been overwritten.
2. A fresh control uses a frozen source copy taken after sequential journal
   simplification but before batching. Its reports are
   [pre-batch-sequential-journal.jsonl](pre-batch-sequential-journal.jsonl) and
   [pre-batch-sequential-zero.jsonl](pre-batch-sequential-zero.jsonl). This separates
   journal-index removal from the subsequent batching work.
3. The batched implementation reports revision `explicit-batching-sequential`,
   with result batch limit 16, in [explicit-batching.jsonl](explicit-batching.jsonl)
   and [explicit-batching-zero.jsonl](explicit-batching-zero.jsonl).

Every run uses fresh backend state and the same 64-product commerce fixture:
64 ingested changes, 256 tasks, 128 oracle-verified outputs, 192 coordination
records, and 769 journal records. The main sweep uses worker capacities
1, 2, 4, 8, and 16, a configured 10 ms delay per invocation, and two repetitions.
The zero-delay control uses capacities 1, 4, and 16 with one repetition.
Admission batch size is 128; the admitted-task cap is 1,024. Results are collected
only when already available, with no intentional collection delay.

Tests and other benchmark workloads do not run concurrently with accepted timed
runs. Source builds for the frozen control and current implementation use
separate Cargo target directories. An earlier shared-target attempt reused the
control executable for the supposed after-run; those outputs were rejected and
are not included in the accepted artifacts.

## Reading the comparison

The accepted runs show a large benefit once several workers can supply ready
results. With 10 ms configured worker delay, durable-profile medians are:

| Workers | Pre-batch drain | Batched drain | Speedup | Result-wait p95 bound: before / after | Mean actual result batch |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 8.777 s | 8.268 s | 1.06× | 0.111 / 0.135 ms | 1.00 |
| 2 | 5.306 s | 4.938 s | 1.07× | 13.107 / 11.534 ms | 1.47 |
| 4 | 5.257 s | 2.352 s | 2.23× | 60.817 / 12.583 ms | 2.40 |
| 8 | 5.292 s | 1.253 s | 4.22× | 150.995 / 14.680 ms | 4.38 |
| 16 | 5.297 s | 0.666 s | 7.95× | 335.544 / 16.253 ms | 8.00 |

At sixteen workers, throughput rises from about 48 to 384 tasks/s. The measured
median journal append-sync count is 90 rather than the control's inferred 769;
SQLite commits containing CAS writes fall to 120. The control used individual
CAS commits and performs 448 successful record writes/commits in this particular
fixture. That control commit count is inferred from the implementation and graph,
not measured by a counter. All 256 tasks, 128 output documents, 192 coordination
records, and 769 journal entries are preserved and verified.

The low-concurrency result is deliberately less dramatic. One worker has a mean
result batch size of one, so completion writes cannot share a commit with other
results. It still benefits from task-creation journal groups, reducing append
syncs to 642, but CAS commits remain 448. The gain increases with the number of
ready results rather than requiring an artificial collection delay.

The zero-delay durable control falls from 5.299 to 0.580 seconds at sixteen
workers (9.13×), with 77 append syncs and 113 measured CAS commits. The memory
profile's main sweep improves from 0.362 to 0.241 seconds (1.50×) at sixteen
workers; its zero-delay control improves from 0.315 to 0.029 seconds (10.87×).
Fewer admission/application passes amortize CPU and dispatch overhead as well as
durable commit costs. Results reflect the full stage implementation, including
corrected admission accounting, fair deferred-result handling, and native cached
statement execution; they are not a syscall-isolated measurement of fsync alone.

The original indexed-journal result was 5.268 seconds at sixteen workers. Its
[comparison against batching](batching-vs-original.md) is consistent with the
fresh-control result. Index removal alone leaves the original approximately
49-task/s durable ceiling largely unchanged.

The coordinator remains occupied about 98% of drain time at sixteen workers in
the batched durable run. Batching makes each coordination turn serve more work;
it does not remove the sequential coordination boundary. The next concurrent
experiment can test overlapping independent entity/result operations and
automatic writer grouping against these new measurements. No such actor or
background write combiner is implemented in this stage.

The generated [main comparison](batching-comparison.md) and
[zero-delay comparison](batching-zero-comparison.md) match workload configuration
keys and verify identical output, task, record, and journal volumes before
calculating ratios. Drain time excludes initial startup and ingestion, which are
reported separately in the JSON. Speedup compares the control and batching at
the same worker capacity; it does not compare against one worker.

`result_wait` is worker return to the start of the first application attempt.
`result_apply` is per-invocation settlement latency; members of a batch overlap.
`result_batch_apply` measures actual serialized batch service, including deferred
attempts. `amortized_result_apply_ms` divides that service time by accepted
invocations. These latency and service-cost measures should not be interchanged.
Coordinator occupancy includes awaited storage I/O and is not CPU utilization.

Native diagnostics measure journal append-sync attempts and known SQLite CAS
commits containing writes. They exclude journal startup/repair synchronization
and SQLite configuration/migration/deletion commits. These are call/commit
counts, not storage-device flush measurements. The unbatched control predates
these counters; its one-sync-per-record implementation permits the comparison
tool to infer append-sync count from journal length. Memory journals perform no
file synchronization.

A result batch limit of one still benefits from grouped task-creation journaling.
Input ingestion remains sequential and uses individual CAS calls in this stage.
The pending index, frozen input semantics, per-input ordering, CAS checks, and
strict coverage rule remain in force. SQLite's internal batch transaction is an
adapter optimization; portable callers require only independent per-record CAS
outcomes and tolerate partial success. See [the batching contract](../batching.md).

## Reproduction and provenance

The current implementation can be measured with:

```sh
nix develop --command env RIPPLE_BENCH_ENTITIES=64 RIPPLE_BENCH_REPETITIONS=2 RIPPLE_BENCH_PARALLELISM=1,2,4,8,16 RIPPLE_BENCH_WORKER_MS=10 RIPPLE_BENCH_RESULT_BATCH=16 RIPPLE_BENCH_REVISION=explicit-batching-sequential RIPPLE_BENCH_OUTPUT=/tmp/batched.jsonl cargo bench --bench backends
nix develop --command env RIPPLE_BENCH_ENTITIES=64 RIPPLE_BENCH_REPETITIONS=1 RIPPLE_BENCH_PARALLELISM=1,4,16 RIPPLE_BENCH_WORKER_MS=0 RIPPLE_BENCH_RESULT_BATCH=16 RIPPLE_BENCH_REVISION=explicit-batching-sequential RIPPLE_BENCH_OUTPUT=/tmp/batched-zero.jsonl cargo bench --bench backends
nix develop --command cargo run --example compare_benchmarks -- docs/benchmarks/pre-batch-sequential-journal.jsonl /tmp/batched.jsonl
```

The executed after-runs use a clean target directory at
`/tmp/ripple-batched-target.bktFQM`. The frozen control source is at
`/tmp/ripple-pre-batch.ErpC13`, compiled with `--manifest-path` and a distinct
target directory. Its source archive SHA-256 is
`ac4058e44284d919061caa047a593f6cd161a4944669c02edc5cef0c2f0e348b`.
The [after-source checksums](explicit-batching.sources.sha256) identify the
engine, adapters, driver, benchmark, dependency lockfile, and Nix environment.
Temporary control-source paths are local validation artifacts, not a permanent
source distribution.

These bounded preload-and-drain measurements establish this implementation's
behavior on the development filesystem. They do not qualify continuous arrivals,
long-running history growth, multi-tenant fairness, power-loss durability, or
production capacity.
