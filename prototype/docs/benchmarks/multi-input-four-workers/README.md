# True multi-input tasks: four sequential workers, zero simulated delay

This is the first comparison using the task granularity in the authoritative
[design](../../design.md#scheduling-and-bounded-execution). Actual compatible
multi-entity tasks are durably created before dispatch. Four worker task slots
are available throughout, and each task processes its entities sequentially with
zero synthetic processing time. No hidden entity-worker concurrency is added.

The model now exhibits the expected amortization: entity write count remains
fixed while task envelopes, result applications, commits and syncs are shared.
Both coordinator designs benefit strongly from larger tasks. The concurrent
owner additionally overlaps independent I/O and shares backend commits.

## What changed

`TaskBatch` is a durable execution envelope containing stable frozen input IDs.
Each input retains its own bounds, metadata, scope, revision, lifetime, progress,
completion and reconciliation. Creation is one `TaskBatchCreated` event per
actual task, rather than merely an append batch of independent singleton tasks.
New tasks are admitted only for free worker slots. Existing singleton APIs and
old journal records remain readable. See [the protocol/API](../../multi-input-tasks.md)
and decisions P30/P31 in [the log](../../prototype-decisions.md).

The four-worker scenario uses the same task packing and worker-to-owner result
protocol in both modes: one task's ready input results are submitted together.
The sequential owner serializes those calls through a mutex; the concurrent
owner admits overlapping calls and installs both backend combiners. This is a
comparison within the new task protocol, not a replay of the old singleton
scenario driver's cross-task ready-result collection policy. Earlier numerical
ceilings do not describe this experiment.

## Setup and validation

There are **84 timed runs**:

- 48 file runs: 64/256 products, task caps 1/8/32/128, sequential or concurrent
  with four active coordinator operations, three repetitions.
- 12 file controls: cap32, 64/256 products, concurrent limits1/16, three repetitions.
- 12 memory controls: cap32, 64/256 products, sequential/concurrent4, three repetitions.
- 12 live-arrival file runs: 64 products, cap32, offered rates5/200/unpaced burst,
  sequential/concurrent4, two repetitions.

Worker slots and Tokio runtime threads are fixed at four. Worker callback delay
is zero in every row; no source/API sleeps are used. Fixture lookup/assembly
still executes real instructions, and its elapsed cost is recorded separately.
For the 256-product file runs it was approximately 5–25 ms per run, much smaller
than measured coordination time. Blocking SQLite/file operations use Tokio's
blocking pool; that does not create extra entity-worker lanes.

Task bytes are capped at 1 MiB, input count at the selected cap, and the producer
window at 16 in both designs. Input admission is bounded by 1024 live inputs.
Every run starts with fresh backend state. Tests and builds did not overlap
accepted timing. Revision/source checksums are retained. Order is fixed rather
than randomized; three/two samples do not establish confidence intervals.

Every run verifies the complete output map, identities, definition versions,
values and coverage. Journal inspection proves actual durable compatible task
membership, size/count/byte caps, unique input IDs, per-input completion and
reconciliation, and agreement with the reported task histogram. The pending
index is empty at completion. Measured task-slot and entity-callback peaks never
exceed four. These are finite commerce experiments, not sustained-arrival or
power-loss qualification. Sources and output documents remain fixture data in RAM;
coordination and journal state are durable in the file profile.

## Main durable comparison

**256 products, 1024 frozen inputs**, median drain seconds across three runs.
Ingestion precedes the drain; the table isolates task coordination from ingress.
Concurrent mode permits four coordinator operations and still only four workers.

| Max entities/task | Actual task count | Mean entities/task | Sequential s | Concurrent s | Sequential / concurrent throughput ratio |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1024 | 1 | 21.796 | 16.858 | 1.29× |
| 8 | 128 | 8 | 2.963 | 2.128 | 1.39× |
| 32 | 32 | 32 | 0.875 | 0.585 | 1.50× |
| 128 | 8 | 128 | 0.323 | 0.270 | 1.20× |

At cap32, concurrent drain ranges were 0.577–0.605 s; sequential ranges were
0.869–0.878 s. Each run completed the same 1024 inputs. The concurrent task
callbacks took roughly 10 ms total, so simulated processing did not explain the
0.585-second drain. The larger cap128 reduces both designs' costs further,
while the relative benefit of concurrency narrows as fewer tasks/phases remain.
This is not a latency/fairness qualification for arbitrarily large tasks.

The smaller backlog shows the same trend:

| Max entities/task | Sequential s, 64 products | Concurrent s, 64 products | Actual task count |
| ---: | ---: | ---: | ---: |
| 1 | 4.618 | 3.612 | 256 |
| 8 | 0.617 | 0.462 | 32 |
| 32 | 0.195 | 0.144 | 8 |
| 128 | 0.120 | 0.109 | 4 |

With only 64 compatible entities in each work class, cap128 yields actual tasks
of 64 entities, not padded batches. At 256 products, it yields tasks of 128.
The histogram proves that actual task size responds to available ready backlog.

## Entity writes stay fixed; durable coordination is amortized

All 84 rows have exactly **seven applied entity CAS writes per product**. That
is 448 for 64 products and 1792 for 256 products. This fixture has distinct
relationships and one-input-per-entity/work-slot responsibilities, so no logical
work disappeared as tasks grew.

For 256 products, median native counts over the entire ingress-plus-drain case:

| Task cap | Sequential CAS writes | Concurrent CAS writes | Sequential CAS commits | Concurrent CAS commits | Sequential journal syncs | Concurrent journal syncs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1792 | 1792 | 1792 | 1706 | 2684 | 2503 |
| 8 | 1792 | 1792 | 448 | 365 | 343 | 315 |
| 32 | 1792 | 1792 | 304 | 223 | 86 | 80 |
| 128 | 1792 | 1792 | 268 | 186 | 21 | 21 |

CAS counters include ingestion. SQLite commits are not filesystem fsync counts.
Journal counters exclude startup syncs and include actual execution appends;
the benchmark subtracts its startup diagnostic snapshot.

Journal record counts also fall because creations now encode real groups:
3073 records at cap1, 2081 at cap32, and 2057 at cap128, including initialization.
The 2048 per-input completion/reconciliation records remain. Grouping does not
change their durability order or require multi-record transactional semantics
from the public store interface.

## Operation limit: a useful serialization control

With cap32 and 256 products:

| Coordinator | Ingest s | Drain s | Ingest plus drain s |
| --- | ---: | ---: | ---: |
| Sequential owner | 1.080 | 0.875 | 1.958 |
| Concurrent owner, limit1 | 1.145 | 0.857 | 2.060 |
| Concurrent owner, limit4 | 0.760 | 0.585 | 1.337 |
| Concurrent owner, limit16 | 0.248 | 0.594 | 0.844 |

The limit-one drain is close to the sequential owner now that task semantics
match. At four operations, independent task application overlaps. Raising the
limit to16 adds ingress concurrency with the fixed producer window16, but cannot
create sixteen worker-result operations: only four task workers exist. This is
why ingestion improves substantially while drain time is effectively unchanged.
The columns are separately summarized medians and need not sum exactly.

The memory control at cap32/256 products drained in 0.214 s sequentially and
0.170 s concurrently. Backend-call and driver costs remain even without file
syncs; zero artificial worker delay does not mean zero system overhead.

## Sparse traffic versus accumulated work

Offered rates are finite producer schedules for 64 unique changes; rate zero is
an unpaced burst. Measurements include ingestion, task execution and waiting for
the producer. At 5/s the producer schedule alone lasts about12.6 seconds. Live
rows have two samples per design.

| Offered changes/s | Mean task size: sequential / concurrent | Largest actual task | Sequential elapsed s | Concurrent elapsed s |
| --- | ---: | ---: | ---: | ---: |
| 5 | 1 / 1 | 1 | 12.678 | 12.672 |
| 200 | 15.06 / 14.64 | 32 | 0.630 | 0.480 |
| Burst | 32 / 23.47 | 32 | 0.474 | 0.358 |

At low traffic, singleton tasks dispatch immediately; no artificial collection
wait manufactures a full task. At200/s, ready work accumulates and tasks grow
up to32. In the burst, the concurrent producer/owner can create a few early small
tasks while ingress is still in progress, so its mean size is below32. It still
finishes sooner through shared commits and overlap. Task-size medians/fractional
task counts summarize two independent integer-valued runs.

These settings support the requested mental model: increasing backlog grows
actual tasks and amortizes coordination while worker capacity stays unchanged.
They do not establish an optimal task cap or a production arrival-rate limit.

## Reproduction

- Main rows (historical artifact removed), operation controls (historical artifact removed),
  memory rows (historical artifact removed), live arrivals (historical artifact removed).
- Machine-readable summary (historical artifact removed), analysis program (historical artifact removed),
  source checksums (historical artifact removed), campaign script (historical artifact removed).

Historical reproduction commands using removed experiment artifacts were retired.


The script refuses to overwrite an existing primary artifact. The benchmark
supports `RIPPLE_TASK_BENCH_BACKENDS`, `BACKLOGS`, `INPUTS`, `MODES`, `REPETITIONS`,
`ARRIVALS`, `INGEST_PARALLELISM`, `TASK_BYTES`, `REVISION`, and `OUTPUT`, all with
the `RIPPLE_TASK_BENCH_` prefix. Modes are `sequential` or `concurrent:<limit>`;
arrivals accept `preload` or offered rates, including0 for burst. Its defaults
are broader than this accepted campaign, so use explicit filters for comparisons.

## Subsequent sustained-load qualification

The [sustained mixed-load report](../sustained-mixed/README.md) adds continuous
changes at Price, Variant and Product levels, with the same four sequential
workers and zero simulated delay. It exposes selection starvation and repeated
candidate reads that these preload-and-drain timings do not qualify. Those
issues remain open; task batching alone does not establish publication fairness.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
