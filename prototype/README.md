# Ripple Views

Task execution defaults to **ephemeral** (memory-only execution state backed by
durable entity demand). Explicit **checkpointed** execution journals frozen
inputs, applied-page continuations and final outcomes. See
[execution modes](docs/task-execution.md) for APIs and recovery guarantees.

Ripple Views maintains materialized views by propagating incoming changes through
affected entities and scheduling view refreshes. **Ripple** names that propagation;
**Views** names the derived representations.

The Rust/Tokio prototype runs as one process and logical partition, using SQLite
for durable demand/coverage and an optional checkpointed execution journal.
Storage, journal, resolver and materializer traits permit replacement adapters.

The implementation separates ingestion, scheduling, task lifecycle and task
storage behind the public `Engine` facade. Start with the
[component walkthrough](docs/component-walkthrough.md) for interfaces and call
sequences, or the [component map](docs/component-map.md) for ownership boundaries.

It supports **multi-entity tasks**, per-input completion/recovery,
bounded concurrent coordination, and opportunistic CAS/journal write combining.
The current comparison uses **four task workers**, sequential entity callbacks
within each task, and zero simulated processing delay. Task size grows with ready
backlog up to configured count/byte limits; it does not wait for a full batch.

## Run and validate

Use the development shell in `flake.nix` from the repository root:

```sh
nix develop --command cargo test --all-targets
nix develop --command cargo fmt --check
nix develop --command cargo clippy --all-targets -- -D warnings
nix develop --command env RIPPLE_TASK_BENCH_BACKLOGS=64 RIPPLE_TASK_BENCH_INPUTS=1,32 RIPPLE_TASK_BENCH_MODES=sequential,concurrent:4 RIPPLE_TASK_BENCH_REPETITIONS=1 cargo bench --bench task_batches
```

The benchmark checks complete commerce outputs and durable task/input transitions
outside timing. Its broader defaults and the sustained-load commands are in the
[prototype guide](docs/prototype.md) and [experiment index](docs/benchmarks/README.md).
The `commerce` example and `backends` benchmark retain the legacy single-input
profile for compatibility; their configurable worker sweep is a different experiment.

## Current evidence and limits

The regular suite covers component boundaries, concurrency and recovery. The
[multi-input comparison](docs/benchmarks/multi-input-four-workers/README.md) shows
coordination amortization while entity CAS writes stay fixed. The
[five-minute mixed-source run](docs/benchmarks/sustained-mixed/README.md) validated
150 changes/s in its configuration: 45,000 changes across Prices, Variants and
Products, no drops, and a verified final output state after drain.

Those measurements used the previous first-fit task selector; observed
oldest-dirty age reached 32 s. Admission now supports configurable
[round-robin and max-latency policies](docs/scheduling.md), with selection scoped
to bounded discovery windows. A fresh [five-minute policy comparison](docs/benchmarks/sustained-mixed/policy-comparison/README.md)
at 150 changes/s measured per-change publication p95 of 7.303 s for round robin
and 2.355 s for max latency, with zero drops and verified final outputs in both
runs. These are workload-specific observations, not production latency bounds.
Candidate revalidation and SQLite read/write coupling remain follow-up targets.
Sources and benchmark outputs are in memory, while the file profile persists
coordination and execution history.

## Documentation

Start with the [documentation map](docs/README.md). The authoritative documents
in `docs/` distinguish the implemented prototype from the broader system design:

- [System design and invariants](docs/design.md), [state/recovery model](docs/data-model.md), and [partition ownership](docs/partitioing.md).
- [Multi-input tasks and four-worker scenarios](docs/multi-input-tasks.md).
- [Concurrent coordination](docs/concurrency.md) and [independent batching contracts](docs/batching.md).
- [Decision log](docs/prototype-decisions.md), [validation](docs/validation.md), and [experiment history](docs/benchmarks/README.md).

`specs/` contains draft or consolidated historical work, not authoritative
implementation documentation. The prototype implements ephemeral and checkpointed execution;
checkpoint promotion, distributed claims/reassignment, lifecycle changes and
snapshot/GC protocols remain separate work.
