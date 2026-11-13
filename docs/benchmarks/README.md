# Experiment index

Results are scoped to the source version, task model, backend promises, workload
and timing boundaries recorded in each report. Later experiments changed those
conditions. Do not pool revisions or treat an old ceiling/crossover as a current
capacity limit. The new testing campaign retains final written reports and
reusable harnesses; transient raw results, logs and source snapshots were removed
at user request after verification. Older committed benchmark evidence remains.
Accepted measurement tables have not been rewritten to suggest new timings.

## Current task model

| Experiment | Fixed conditions | Evidence |
| --- | --- | --- |
| [Five-minute lane comparison](read-lanes/load-comparison.md) | Current separated/on versus fresh shared/off; 150/s, 300s each; identical trace | 90000 verified changes; p95 181→48ms, worse maximum, CPU +39%, scans10.23×; one pair, no capacity qualification. |
| [Contribution screens](contribution-screens/report.md) | Fixed max-latency policy; explicit matched traces; queued/direct, ephemeral/checkpointed, native/portable controls | 16 verified 60s screens plus 12 smoke runs; mixed latency/cost effects; short screens do not establish promoted causal claims. |
| [Sequence and backlog probe](policy-sequence/README.md) | Logical unit service; production Engine on memory; same offers and service slots | Isolates ordering under spare capacity and exposes bounded/forward discovery limits; not a wall-time capacity benchmark. |
| [Repeated policy baseline](test-plan-baseline/report.md) | Five valid alternating 300s pairs; 150/s; four workers; 1024 chains | Correctness passed; time variation and publication debt failed repeatability. Overlapping recovery attempts excluded from primary pairing. |
| [Ephemeral ready-queue rerun](sustained-mixed/policy-comparison/ephemeral-ready-comparison.md) | Both policies; four workers; 1024 chains; 150 changes/s for 300 s each; queue target8/watermark4 | Verified 45,000 changes per policy; previous/new latency and coordination-cost comparison. One run per policy; combined architecture change. |
| [Policy publication-latency comparison](sustained-mixed/policy-comparison/README.md) | Round robin and max latency; four workers; 1024 product chains; 150 changes/s for 300 s each | Exact per-change min/max/average/p95 with 45,000 observations per policy, zero drops, final output and replay oracles. Raw durations independently verified. One run per policy. |
| [Sustained mixed-source load](sustained-mixed/README.md) | Previous first-fit selector; real durable multi-input tasks; four sequential workers; zero simulated delay; all three source levels | Calibration plus 300 s at 150 changes/s, full source-version oracle after drain. Includes phase telemetry, oldest-dirty age, backlog and a saved admission-starvation probe. |
| [Multi-input four-worker comparison](multi-input-four-workers/README.md) | Four sequential workers; zero simulated delay; task caps 1/8/32/128; 64/256 products | 84 verified runs distinguish entity writes from task envelopes, CAS commits and journal syncs. Shows actual task sizes growing with backlog. Finite cases do not establish sustained fairness. |

The historical first-fit sustained run used 1024 product chains and ideal in-memory source/publication
versions. Its highest validated point was 150 changes/s; 200/s failed publication
stability although acknowledgements kept up. The run observed 32 s publication lag.
Backend-call time includes queueing and overlap; it is not additive CPU or pure
fsync time. Consult the report before interpreting percentages or capacity.

## Historical singleton-task iterations

These experiments used one input per task. Explicit result/write groups did not
turn those inputs into multi-entity tasks. Their results were valid for their
recorded implementations and protocols, but do not answer the current fixed-four-
worker task-amortization question.

| Stage | Report | What changed or was learned |
| --- | --- | --- |
| Initial prototype | [Historical validation](../validation-history.md) | Early smoke results overlapped a scale test and are explicitly not an isolated baseline. |
| Indexed-journal worker sweep | [Interpretation](interpretation.md), [table](coordination-concurrency.md), [zero-delay control](coordination-zero-delay.md) | Demonstrated a serialized coordination ceiling in that revision. The historical journal lookup index was subsequently removed. |
| Index-free journal control | [Main table](pre-batch-sequential-journal.md), [zero-delay table](pre-batch-sequential-zero.md) | Fresh control separated index removal from later write/result batching. |
| Explicit batching | [Comparison](batching-results.md) | 87-test stage; grouped independent CAS/results and journal appends under a sequential owner. |
| Concurrent owner and combiners | [62-run report](concurrent-results.md) | 101-test stage; low worker counts fragmented ready-result groups and regressed relative to explicit sequential batching. |
| Operation-limit doubling | [70-run report](coordinator-doubling/README.md) | Fixed 16 workers; limits 1–32. The new singleton actor at limit 1 did not reproduce the old driver's performance. |
| Arrival/backlog pressure | [104-run report](load-pressure/README.md) | Singleton streamed/preloaded comparisons with larger worker pools showed workload-specific crossovers. Worker-count changes and driver protocols prevent transplanting its thresholds to the fixed-four-worker task model. |

For current status and test scope, see [validation](../validation.md).
The historical 38/87/101/116 test counts describe earlier stages, not separate
current configurations. Timing artifacts are evidence, not performance tests
that should run implicitly during `cargo test`.

## Entry points and units

| Entry point | Purpose |
| --- | --- |
| `cargo bench --bench task_batches` | Current multi-input task comparison. Rows identify `worker_slots`, `task_input_limit`, `coordination_operations`, source count and arrival model. |
| `sustained` example / `sustained-mixed/run-stage.sh` | Open-loop mixed-source qualification; use a fresh artifact directory. Includes one-second metrics and final source-version/replay oracles. |
| `cargo bench --bench backends` | Legacy singleton worker-concurrency comparison. Rows use `parallelism` for worker capacity and `coordination_parallelism` for actor operation limit. |
| `admission_fairness_probe` example | Checks both configured policies against the historical replenishment-starvation case. Successful execution is a deterministic regression check, not a global fairness qualification. |

Run developer commands through `nix develop --command` from the repository root.
Use the matching report's scripts/filters, including source provenance, for a
reproduction. Neither worker parallelism nor active coordinator operations means
that same number of entity operations occurs inside each task: the current four-
worker profile executes members sequentially.

A change is an incoming source event; an input is a frozen entity/work-slot
responsibility; a task is a compatible group of inputs. Logical mutations,
applied entity CAS writes, physical CAS commits, journal records and journal
syncs are distinct counts. SQLite commits are not filesystem fsync counters.
Phase intervals can overlap and contain backend intervals; adding their totals
cannot reconstruct wall time or CPU consumption.
