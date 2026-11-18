# Reading the coordination benchmark

> Historical experiment: this report measures an earlier singleton-task revision.
> Its timings and conclusions apply to that revision and workload. See the
> [experiment index](README.md), [current multi-input comparison](multi-input-four-workers/README.md),
> and [sustained mixed-load report](sustained-mixed/README.md) for later evidence.

The measured durable implementation stops gaining throughput around two workers.
Additional workers chiefly increase the time completed results wait for the
coordinator. The memory comparison continues to benefit from concurrency until
its own coordinator starts approaching saturation.



This chart uses the recorded 64-product workload: 64 incoming Price changes,
256 engine tasks, and 128 output documents. Each change creates a Price refresh,
Price-to-Variant resolution, Variant-to-Product resolution, and Product refresh.
The main sweep has two repetitions and a configured 10 ms source/API delay per
worker invocation. The zero-delay control has one repetition. Lines connect
measured worker capacities; intermediate capacities were not measured.

## Why adding workers stops helping

Worker execution and coordination use different resources. Workers discover
relationships or assemble and publish a view. The serialized coordinator admits
work, applies target demand, journals completion, and reconciles entity state.
Those coordination operations include awaited storage I/O.

```mermaid
flowchart LR
    D[Durable demand] --> A[Admission and creation journal]
    A --> W[Worker pool]
    W --> Q[Completed results waiting]
    Q --> C[Serialized result application and reconciliation]
    C --> D
```

Admission and result application share the same serialized coordinator. With one
worker, the coordinator sometimes has no result to process while that worker
waits for source data. More workers overlap source waits with coordination. Once
the coordinator is occupied continuously, worker capacity exceeds the rate at
which the engine can accept and durably settle results.

| Durable profile | 1 worker | 2 workers | 16 workers |
| --- | ---: | ---: | ---: |
| Throughput | 29.1 tasks/s | 48.7 tasks/s | 48.6 tasks/s |
| Whole workload drain | 8.79 s | 5.26 s | 5.27 s |
| Coordinator occupancy | 67.3% | 99.7% | 99.8% |
| Mean worker execution | 11.2 ms | 11.1 ms | 11.1 ms |
| Mean wait after worker return | 0.08 ms | 7.49 ms | 262.92 ms |

At sixteen workers, the coordinator occupies roughly 5.25 seconds to settle
256 tasks. That is approximately **20.5 ms of coordinator time per task**, giving
a rate near **1 / 0.0205 = 49 tasks/s**. Increasing the worker pool cannot shorten
that serialized service cost. Result application accounts for about 13 ms per
task; admission/discovery and other owner work account for the remainder.

The measured result wait is specifically the interval from a worker returning to
the coordinator starting to apply its answer. It excludes waiting for worker
capacity and the subsequent application itself. At sixteen workers, a typical
invocation executes for 11 ms and its completed result then waits an average of
263 ms. Most of the extra parallel capacity therefore holds finished answers.
The driver's bounded result buffer applies backpressure; this batch does not
have an unbounded queue.

## What the four panels establish

- **A — Durable throughput:** capacity rises from 29 to 49 tasks/s between one
  and two workers, then remains approximately flat through sixteen.
- **B — Memory comparison:** throughput rises from 66 to 760 tasks/s, an 11.6×
  speedup at sixteen workers. Worker concurrency is effective when coordination
  costs are lower. This profile has different durability guarantees.
- **C — Completed-result waiting:** worker execution remains near 11 ms while
  acceptance wait rises sharply. Adding workers changes where time is spent.
- **D — Coordinator occupancy:** the file profile reaches almost 100% at two
  workers; the memory profile reaches about 95% at sixteen. This locates each
  implementation's emerging coordination limit.

Coordinator occupancy is the fraction of wall time spent in serialized engine
operations, including awaiting backend I/O. It is not CPU utilization: the owner
can be occupied while its OS thread sleeps waiting for storage. A CPU profile is
needed before attributing the limit to computation.

## Why the zero-delay control matters

The gray lines remove the simulated source/API delay. In the durable profile,
drain time remains approximately 5.24 seconds at one, four, and sixteen workers,
with throughput around 49 tasks/s. Worker calls then average only about
0.02 ms. Making worker execution hundreds of times faster still leaves the same
coordination ceiling once source waiting has been hidden.

The memory control reaches about 840–875 tasks/s and also stops benefiting from
extra workers. Its admission/discovery loop becomes the predominant cost. Every
implementation has a coordination limit; the backend and admission policy move
that limit.

## What to change next

The evidence points to reducing the coordinator's work per result:

1. Batch independent journal transitions behind fewer durable synchronizations,
   retaining commit-before-dispatch and commit-before-reconciliation ordering.
2. Reduce admission scans and authoritative rereads of records whose work slots
   are already in flight. The pending index already excludes settled records.
3. Measure journal sync, SQLite commits, candidate reads, and in-flight checks
   separately before choosing the next optimization.

The current measurements identify the limiting phase, not the individual system
call responsible. They cover small preload-and-drain batches on this filesystem.
Larger histories, sustained arrivals, tenant fairness, and production capacity
need separate experiments. About 49 engine tasks/s corresponds to roughly twelve
source changes/s for this particular four-task commerce graph; a different graph
has a different relationship between those rates.

## Reproduce the illustration

The SVG is a standalone, scalable artifact generated with Plotters from the
recorded JSONL. The plotting example reproduces this specific 64-product report.

Historical reproduction commands using removed experiment artifacts were retired.


See the raw sweep (historical artifact removed), raw control (historical artifact removed),
[numeric comparison](coordination-concurrency.md), and [validation record](../validation.md).

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
