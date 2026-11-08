# Ripple Views

Ripple Views maintains materialized views of source data by propagating the impact of incoming changes through affected entities and scheduling view refreshes.

**Ripple** names the rippling effect of changes through those entities. **Views** names the derived representations the system keeps up to date.

A Rust/Tokio single-instance prototype now implements durable demand, impact
resolution, and view coverage using SQLite and a local journal. Storage, journal,
resolver, and materializer traits allow replacement backends and workers.

```sh
nix develop --command cargo run --example commerce -- /tmp/ripple-commerce 10
nix develop --command cargo test
nix develop --command cargo clippy --all-targets -- -D warnings
nix develop --command cargo bench --bench backends
```

The example accepts `directory products parallelism worker_delay_ms`. For example,
`cargo run --example commerce -- /tmp/ripple-parallel 100 8 10` inside the Nix shell
runs eight workers with a simulated 10 ms source/API delay. The benchmark sweeps
1, 2, 4, 8, and 16 workers by default and reports worker execution, coordination
occupancy, result queueing, and speedup. See the guide for environment controls.

The example uses fixture source data and an in-memory output destination; engine
coordination state and task history persist in the supplied directory. Use a new
directory for a fresh run.

See [prototype usage, scenarios, and qualification limits](docs/prototype.md)
and the [decision log requiring further validation](docs/prototype-decisions.md).
The [validation record](docs/validation.md) records exercised workloads and limits.
The [explicit batching contract](docs/batching.md) describes per-record CAS
outcomes, shared durable writes, and deferred-result retries. The coordinator
remains sequential; automatic writer queues and concurrent coordination are the
next measurement stage.
The [batching results](docs/benchmarks/batching-results.md) compare matched runs
with the saved baseline and report native commit/synchronization counts.
The earlier [concurrency comparison](docs/benchmarks/coordination-concurrency.md)
and [zero-delay control](docs/benchmarks/coordination-zero-delay.md) document the
pre-batching ceiling. Generate tables from new JSONL reports with
`cargo run --release --example summarize_benchmark -- results.jsonl` inside the
Nix shell.

## Design documentation

The authoritative system documentation lives in `docs/`:

- [System design, time coverage, and invariants](docs/design.md)
- [Data model, storage, and recovery](docs/data-model.md)
- [Partitioning and cooperative reassignment](docs/partitioing.md)

In-progress design work and supporting examples live in `specs/` and are to be
consolidated into `docs/`. They are not authoritative:

- [Domain vocabulary](CONTEXT.md)
- [Design requirements](specs/design-spec.md)
- [Engine architecture](specs/engine-spec.md)
- [Storage and task journal contract](specs/storage-requirements.md)
- [Example entities and views](specs/example-model.md)
- [Price change execution example](specs/price-flow-example.md)
