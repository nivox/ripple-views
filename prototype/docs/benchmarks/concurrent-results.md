# Concurrent coordinator measurements

> Historical experiment: this report measures an earlier singleton-task revision.
> Its timings and conclusions apply to that revision and workload. See the
> [experiment index](README.md), [current multi-input comparison](multi-input-four-workers/README.md),
> and [sustained mixed-load report](sustained-mixed/README.md) for later evidence.

At this revision, the concurrent coordinator passed the recorded correctness checks.
**It was slower than the explicit-batching sequential coordinator on this local
SQLite/file workload.** Independent I/O overlaps correctly, but immediate
parallel result submissions fragment batches and increase durable write work.
The short actor transitions are not saturated in these runs.

The protocol and metrics are documented in [concurrency.md](../concurrency.md).
Provisional choices are logged as P26–P29 in
[the decision log](../prototype-decisions.md). Keep the sequential profile as the
performance control; concurrency is a capability, not a measured speedup here.

## Experiment

All timed runs used 64 commerce products, 64 source changes, 256 tasks, 128
independently verified output documents, 192 coordination records and 769 journal
records. Each run checked contents and coverage, reopened engine state and,
for file storage, released the lock and reopened the files. Result batches were
capped at 16, admission batches at 128, and admitted tasks at 1024. The concurrent
mailboxes had capacity 64. Fixtures and output documents stayed in RAM in both
profiles; only coordination state and execution history were durable in the file
profile.

The main sweep used workers 1/2/4/8/16, 10 ms artificial worker latency, eight
active coordinator operations, both backend profiles and two repetitions. A
fresh sequential sweep repeated those settings. A zero-delay sweep used workers
1/4/16 and one repetition. Separate file-only runs varied the concurrent
operation budget through 1/2/4/16 with workers 1 and 16, two repetitions each;
the main sweep supplies budget 8. These are 62 timed runs. No tests, scale tests,
or builds ran alongside the accepted timed sweeps. Timing order was fixed, and
two samples do not establish confidence intervals or production capacity.

The recorded source starts from Git commit
`600a0ea1eca3ce64599505f57467850f12be2a13` plus the working changes captured by
the source checksums (historical artifact removed). The same freshly
built executable ran both coordinator modes; raw rows include mode, operation
budget and revision. The saved prior baseline was preserved unchanged.

## Durable storage: worker sweep

Medians across the two runs. Slowdown is concurrent drain time / fresh sequential
drain time. Result delay is the mean time from worker return through acceptance,
computed as `result_wait.mean_ms + result_apply.mean_ms` within each run before
taking medians. This includes queueing and durable application in both profiles.

| Workers | Fresh sequential s | Concurrent, 8 ops s | Slowdown | Mean result delay: sequential / concurrent ms | Journal append syncs: sequential / concurrent |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 8.318 | 8.727 | 1.05× | 15.578 / 15.865 | 642 / 642 |
| 2 | 4.396 | 5.188 | 1.18× | 17.628 / 19.864 | 405 / 610 |
| 4 | 2.340 | 3.662 | 1.56× | 19.893 / 29.870 | 279.5 / 527 |
| 8 | 1.222 | 2.357 | 1.93× | 21.042 / 41.566 | 144 / 341 |
| 16 | 0.693 | 1.445 | 2.09× | 25.764 / 51.047 | 90 / 219 |

At 16 workers, the saved explicit-batching baseline drained in 0.666 seconds;
the fresh control's 0.693 seconds supports the same conclusion. Concurrent drain
throughput was about 177 tasks/s. Its mean explicit result batch contained 1.64
inputs, versus 8 in the fresh sequential control. It used 219 journal append
syncs versus 90, and 189 known SQLite CAS commits versus 120. CAS counters include
ingestion, which is itself concurrent in the new profile; they are not isolated
drain counters or filesystem fsync counts. Journal counts include initialization
but have no ingestion appends.

The actor spent about 2.34% of wall time handling memory transitions. Summed
operation intervals / wall time were about 5.19, showing several outstanding
operations despite the low owner occupancy. These intervals include backend
waits and operation-local CPU work. They do not measure CPU utilization.

Worker callbacks stayed close to 11 ms, while result delay doubled. Worker
utilization fell from approximately 26% to 12%. The invocation limit includes
results awaiting acceptance, so those waits reduce capacity available for new
callbacks. A low `result_wait` alone can be misleading: concurrent actor and
backend queueing move inside `result_apply`.

Admission is also a concern: its summed call time increased from 0.168 to 0.952
seconds, and calls increased from 33 to 48. The driver still awaits each admission
call before refilling callbacks. Pending scans revalidate records even when their
slots are occupied, and compete with writes on the shared SQLite connection.
Admission overlaps result jobs, so its sum cannot be added to result durations.
This evidence does not isolate scan time from creation appends or storage queues.

## Durable storage: operation-budget sweep

Worker count is fixed at 16, artificial worker delay at 10 ms, and all other
settings remain the same. Each row has two samples. Only the operation budget
and the result pump's matching submission-concurrency bound change.

| Active operation limit | Drain s | Mean explicit result batch | Journal append syncs | Known CAS commits |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.791 | 8.00 | 78 | 119 |
| 2 | 0.965 | 4.31 | 145.5 | 161 |
| 4 | 1.292 | 2.62 | 209 | 193 |
| 8 | 1.445 | 1.64 | 219 | 189 |
| 16 | 1.312 | 1.07 | 189 | 160 |

One active operation performs best within this concurrent profile, although it
still trails the fresh sequential control. Increasing concurrency consumes
results sooner, leaving fewer ready inputs for each explicit batch. Backend
combiners do share writes from independent calls, but do not fully recover that
lost grouping. At 16 operations the backend grouping improves relative to eight,
so the effect is not strictly monotonic. More allowed overlap is not sufficient
to predict either latency or throughput.

## Memory and zero-delay controls

At 16 workers with 10 ms delay, memory drained in 0.263 seconds concurrently,
versus 0.227 seconds for the fresh sequential control: approximately 16% slower.
This is much smaller than the durable regression and is consistent with extra
message/state-copy overhead plus smaller batches.

With zero artificial delay, the durable concurrent profile took 1.635 seconds
at 16 workers, compared with 0.580 seconds in the saved batching control. Its
266 append syncs compare with 77. Memory took 0.056 versus 0.029 seconds. These
single-sample controls reinforce that worker latency does not explain the
regression; they are not a new production throughput qualification.

## What to improve next

The evidence points to batching and backend/admission contention rather than
saturation of the short ownership loop. It does not yet attribute device time
between SQLite commits and journal syncs. Useful next experiments are:

1. Preserve larger ready-result groups while bounding active result operations
   independently from ingress/admission concurrency. Avoid a timer or full-batch
   barrier; use backlog and active-operation limits as explicit controls.
2. Avoid repeated discovery when enough admitted tasks are already ready; skip
   occupied candidate slots before unnecessary authoritative rereads where safe.
   Measure driver refill delay separately from discovery and creation durability.
3. Instrument writer queue time and native batch service time, plus read/scan
   counts and durations, before choosing a journal or SQLite-specific tuning.
4. Measure sustained arrivals, hot targets, wider payloads and realistic source
   latency. The current graph and preload-and-drain workload do not qualify them.

The default operation budget of eight remains a provisional experimental choice,
not a recommendation for these local durable files. No batching changes the
per-input durability order, per-record CAS guarantees, or restartable task model.

## Artifacts and reproduction

- Main raw sweep (historical artifact removed), [summary](concurrent-coordinator.md).
- Fresh sequential raw control (historical artifact removed),
  [matched comparison](concurrent-vs-fresh-control.md).
- [Comparison with the saved batching baseline](concurrent-vs-batching.md).
- Zero-delay raw sweep (historical artifact removed),
  [comparison](concurrent-zero-comparison.md).
- Operation budgets 1 (historical artifact removed),
  2 (historical artifact removed), 4 (historical artifact removed),
  16 (historical artifact removed); budget 8 is the main sweep.

```sh
nix develop --command env RIPPLE_BENCH_ENTITIES=64 RIPPLE_BENCH_REPETITIONS=2 RIPPLE_BENCH_PARALLELISM=1,2,4,8,16 RIPPLE_BENCH_WORKER_MS=10 RIPPLE_BENCH_COORDINATOR=concurrent RIPPLE_BENCH_COORDINATION_PARALLELISM=8 RIPPLE_BENCH_REVISION=concurrent-coordinator RIPPLE_BENCH_OUTPUT=/tmp/concurrent.jsonl cargo bench --bench backends
nix develop --command env RIPPLE_BENCH_ENTITIES=64 RIPPLE_BENCH_REPETITIONS=2 RIPPLE_BENCH_PARALLELISM=1,2,4,8,16 RIPPLE_BENCH_WORKER_MS=10 RIPPLE_BENCH_COORDINATOR=sequential RIPPLE_BENCH_REVISION=fresh-sequential RIPPLE_BENCH_OUTPUT=/tmp/sequential.jsonl cargo bench --bench backends
nix develop --command cargo run --release --example compare_benchmarks -- /tmp/sequential.jsonl /tmp/concurrent.jsonl
nix develop --command cargo run --release --example summarize_benchmark -- /tmp/sequential.jsonl /tmp/concurrent.jsonl
```

For the operation-budget sweep, set `RIPPLE_BENCH_BACKENDS=file`, workers to
`1,16`, and run each integer budget in a separate invocation and output file.
Use `RIPPLE_BENCH_WORKER_MS=0`, workers `1,4,16`, and one repetition to reproduce
the zero-delay control. Summaries keep revisions, modes and operation budgets
separate rather than pooling incompatible experiments.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
