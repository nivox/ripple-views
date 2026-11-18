# Coordinator concurrency doubling sweep

> Historical experiment: this report measures an earlier singleton-task revision.
> Its timings and conclusions apply to that revision and workload. See the
> [experiment index](../README.md), [current multi-input comparison](../multi-input-four-workers/README.md),
> and [sustained mixed-load report](../sustained-mixed/README.md) for later evidence.

The local durable profile slows down at the first doubling, **from one to two
coordinator operations**. The memory profile improves through four operations,
then regresses at eight. These are workload-specific observations, not general
backend concurrency limits.



## Setup

This campaign ran 70 fresh-backend experiments: two backend profiles, seven
settings (the original sequential owner plus concurrent limits 1/2/4/8/16/32),
and five repetitions. Every repetition ran the sequential control first and
then increased the operation limit by doubling. All timings ran serially, with
no builds or tests alongside them. Engine code was unchanged for this campaign.

Worker capacity stayed fixed at **16**. Every experiment preloaded the same 64
commerce inputs and drained 256 tasks with 10 ms configured callback latency.
The result-batch cap was 16, admission batch 128, admitted-task cap 1024, and
mailbox capacity 64. Each run verified all 128 output documents and coverage,
checked task/journal volume and reopened engine state; file runs also reopened
the released files and checked idle recovery. All 70 experiments passed.
Startup, ingestion and recovery times are recorded separately from drain time.

The file profile uses SQLite and a local journal for durable coordination and
execution history. Fixture sources and destination documents remain in memory
in both profiles. This remains preload-and-drain qualification, not sustained
arrivals, saturation of an external API, or power-loss testing.

## Results

Times and throughput are medians of five repetitions. Ranges are observed
minimum–maximum times, not confidence intervals. Relative throughput uses the
concurrent actor at limit one as its denominator.

| Coordinator limit | Durable drain s | Durable tasks/s | Throughput vs limit 1 | Durable range s | Memory drain s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original sequential owner | 0.672 | 381.1 | 1.20× | 0.655–0.714 | 0.229 |
| 1 | 0.808 | 317.0 | 1.00× | 0.789–0.809 | 0.273 |
| 2 | 0.952 | 268.8 | 0.85× | 0.891–1.055 | 0.260 |
| 4 | 1.354 | 189.1 | 0.60× | 1.258–1.401 | 0.255 |
| 8 | 1.469 | 174.3 | 0.55× | 1.424–1.507 | 0.262 |
| 16 | 1.354 | 189.0 | 0.60× | 1.288–1.449 | 0.271 |
| 32 | 1.334 | 191.9 | 0.61× | 1.309–1.498 | 0.262 |

At two operations, durable throughput is about **15% lower** than at one, and
drain time about **18% higher**. This happened in all five paired repetitions;
even the fastest limit-two run was slower than the slowest limit-one run.
Each doubling from two to four and four to eight was also slower in every
paired repetition. Sixteen partially recovers throughput relative to eight,
so performance is not monotonically worse forever; it still trails limit one
by about 40% in throughput.

Memory improves about **7%** from one to four operations. The first observed
regression is four to eight: approximately 2.5% lower median throughput, with
all five paired repetitions slower. Eight to sixteen is also slower in all
five pairs. These changes are much smaller than the durable effect; five
samples do not establish a production optimum.

A configured limit of 32 reached only **16 actual active operations** in every
durable run (13–16 for memory). With 16 worker invocation slots, this drain
cannot exercise 32 simultaneous worker-result operations. Consequently, the
small change between limits 16 and 32 is not evidence for true 32-way scaling.

## Why concurrency one differs from the old design

One active operation serializes the new coordinator's operations. It still
uses the actor mailbox, result pump, asynchronous writer queues and new driver
scheduling, so it does not reproduce the original synchronous owner path.

The fresh sequential control is **0.672 s**, compared with **0.808 s** at
concurrent limit one: approximately **20% extra drain time**. The observed ranges
do not overlap. Memory shows a similar roughly 19% time gap. Both architectures
produce the same verified result, but their performance baselines are not equal.
This gap should be profiled rather than treated as the cost of concurrent
execution itself; it is already present with concurrent execution disabled by
the operation limit.

At limit one, the durable path uses 78 journal syncs and 119 known CAS commits,
versus 90 and 120 for the old owner. It also has the same mean explicit result
batch size of eight. Thus the baseline gap cannot be explained by more journal
syncs. It includes changed asynchronous sequencing and scheduling; these
measurements do not isolate the contributions. The actor's short transition
time is only about 2.3% of wall time, so that metric alone does not account for
the whole gap. A profile of operation/driver waits is still needed.

## Mechanism behind the durable threshold

| Concurrent limit | Mean explicit result batch | Journal append syncs | Mean result delay ms | Actor busy % |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 8.00 | 78 | 27.87 | 2.29 |
| 2 | 4.20 | 148 | 31.29 | 3.19 |
| 4 | 2.44 | 212 | 44.86 | 2.68 |
| 8 | 1.60 | 223 | 51.56 | 2.34 |
| 16 | 1.08 | 200 | 48.11 | 2.22 |
| 32 | 1.13 | 194 | 50.89 | 2.25 |

Result delay is worker return through acceptance, computed within each run as
`result_wait.mean_ms + result_apply.mean_ms`, then summarized by the median.
This includes all queueing instead of comparing only the differently placed
result-wait boundary. Journal counts include initialization but no input-ingestion
appends. CAS counts in the raw reports include ingestion and must not be treated
as pure drain counts or filesystem sync counts.

Earlier consumption of ready results creates smaller explicit result batches.
The backend combiners still share some writes, but not enough to preserve the
larger groups: the first doubling nearly doubles append sync count. Low actor
busy fractions, stable callback latency, larger result delays and increased
sync work support batching/backend contention as the explanation for this
threshold. This is an inference; native writer queue/service times and
operation-local CPU were not separately profiled. Source-discovery contention
can contribute as well. Default operation limits should therefore remain
experimental; larger concurrency is not a local durable-throughput tuning rule.

## Reproduction and artifacts

The 70 raw trial records, aggregate data, machine-readable analysis, generated
chart, checksums and execution/analysis scripts were removed. The
[full measured table](#full-measured-table) below preserves the accepted summary.

The benchmark now accepts a fixed worker list without requiring a one-worker
control. Such runs record `speedup_vs_one_worker` as null; summaries show a dash
rather than inventing a worker speedup. Coordinator comparisons here are
computed explicitly against operation limit one. `jq` was added to the pinned
Nix development shell for repeatable analysis; flake inputs were unchanged.

Run from the repository root, using a fresh output directory:

Historical reproduction commands using removed experiment artifacts were retired.


## Full measured table

Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Revision | Mode | Ops | Backend | Workers | Samples | Drain s | Tasks/s | Owner % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 10 | coordinator-doubling | concurrent | 1 | sqlite-file+journal-file | 16 | 5 | 0.808 | 317.0 | 2.3 | 11.202 | 10.016 | 18.874 | 17.853 | — |
| 64 | 10 | coordinator-doubling | concurrent | 1 | sqlite-memory+journal-memory | 16 | 5 | 0.273 | 938.0 | 10.5 | 10.759 | 0.784 | 2.621 | 1.173 | — |
| 64 | 10 | coordinator-doubling | concurrent | 2 | sqlite-file+journal-file | 16 | 5 | 0.952 | 268.8 | 3.2 | 11.200 | 6.399 | 20.972 | 24.903 | — |
| 64 | 10 | coordinator-doubling | concurrent | 2 | sqlite-memory+journal-memory | 16 | 5 | 0.260 | 986.0 | 11.2 | 10.902 | 0.218 | 0.590 | 0.956 | — |
| 64 | 10 | coordinator-doubling | concurrent | 4 | sqlite-file+journal-file | 16 | 5 | 1.354 | 189.1 | 2.7 | 11.147 | 7.369 | 27.263 | 38.486 | — |
| 64 | 10 | coordinator-doubling | concurrent | 4 | sqlite-memory+journal-memory | 16 | 5 | 0.255 | 1004.0 | 12.3 | 10.980 | 0.153 | 0.655 | 0.877 | — |
| 64 | 10 | coordinator-doubling | concurrent | 8 | sqlite-file+journal-file | 16 | 5 | 1.469 | 174.3 | 2.3 | 11.147 | 6.564 | 29.360 | 45.142 | — |
| 64 | 10 | coordinator-doubling | concurrent | 8 | sqlite-memory+journal-memory | 16 | 5 | 0.262 | 978.6 | 10.9 | 10.847 | 0.114 | 0.852 | 1.107 | — |
| 64 | 10 | coordinator-doubling | concurrent | 16 | sqlite-file+journal-file | 16 | 5 | 1.354 | 189.0 | 2.2 | 11.241 | 0.007 | 0.018 | 48.097 | — |
| 64 | 10 | coordinator-doubling | concurrent | 16 | sqlite-memory+journal-memory | 16 | 5 | 0.271 | 945.3 | 10.3 | 10.836 | 0.006 | 0.018 | 1.494 | — |
| 64 | 10 | coordinator-doubling | concurrent | 32 | sqlite-file+journal-file | 16 | 5 | 1.334 | 191.9 | 2.2 | 11.212 | 0.008 | 0.025 | 50.881 | — |
| 64 | 10 | coordinator-doubling | concurrent | 32 | sqlite-memory+journal-memory | 16 | 5 | 0.262 | 978.8 | 11.9 | 10.954 | 0.006 | 0.015 | 1.134 | — |
| 64 | 10 | coordinator-doubling | sequential | 1 | sqlite-file+journal-file | 16 | 5 | 0.672 | 381.1 | 98.1 | 11.233 | 8.587 | 14.680 | 15.676 | — |
| 64 | 10 | coordinator-doubling | sequential | 1 | sqlite-memory+journal-memory | 16 | 5 | 0.229 | 1119.9 | 54.4 | 11.063 | 0.896 | 2.884 | 0.759 | — |

Sequential owner occupancy includes awaited I/O; concurrent occupancy excludes it. Concurrent result application includes actor queueing, and batch durations overlap. Rows from different revisions or operation budgets are never pooled.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
