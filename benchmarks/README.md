# Ripple Views benchmarks

This standalone crate drives the public Ripple Views API. It has its own lockfile
and build directory. Run it from the repository root in the pinned Nix shell.

```sh
nix develop --command cargo run --release --locked \
  --manifest-path benchmarks/Cargo.toml --bin stores -- \
  --workload benchmarks/workloads/stores/create-read.toml --layout shared-file --mode bulk --bulk-size 32
```

The store runner accepts `--help` for the full set of options. It prints JSON to
stdout with a top-level `runs` array, each containing an optional `matrix` label
and `trials` array. Pass `--db-dir` to place each fresh trial database in a
temporary subdirectory of a particular filesystem. Use the same filesystem,
workload, caller count, and repetitions for paired comparisons.

## Workload files

Version 1 workloads use TOML with a seed, named key sets, and ordered phases. A
key set selects the source or view store and defines a range of possible keys.
The database opens and the configured store tables are initialized once per
trial. Tables start empty, and creates happen only through explicit operations.
The elapsed time of a phase appears under its `setup` or `benchmark` label.

| Operation | Behavior |
| --- | --- |
| `create` | Takes the next `count` distinct keys from its key set and conditionally creates their records. |
| `read` | Draws `count` keys using the requested distribution. `missing_percent` selects a deterministic share of reserved absent keys, rounded down. |
| `increment` | Draws `count` keys created in earlier phases, reads their current revisions, and conditionally increments a benchmark metadata counter. A conflict triggers a fresh read and recomputation, up to the attempt limit. |

The default distribution is `uniform`. Use `distribution = "hot_set"` and
`hot_keys = N` to draw from a fixed seeded subset of eligible keys. For reads,
`visibility` can be:

- `existing` (default) to select keys created in earlier phases.
- `planned` to race reads against creates in the same phase. Reads that start
  after the create acknowledgment must hit. Reads that finish before the create
  starts must miss. Either result is valid during overlap.
- `acknowledged` to choose uniformly from keys whose creates have succeeded.
  The runner defers such reads if no key is eligible yet. The completion
  schedule affects the eligible set, even when the seed stays the same.

Each phase shuffles its exact operation counts into a trace and uses a shared
pool of callers. It finishes before the next phase. In explicit bulk mode the
runner groups adjacent requests of the same operation, key set and visibility,
up to the configured size. A repeated mutation key starts a fresh batch.
Opportunistic modes submit point calls through the production batching wrappers.
Use `--write-many-size N` to override the caller's write request size
independently of the mode. It submits `write_many` even for a one-record request
and leaves read request sizing to the mode. For a matched comparison, use the
same workload, caller count, and `--write-many-size` for `--mode point` and
`--mode batched-write`. The latter can combine these requests up to
`--batch-items`. A caller request larger than that cap runs intact on its own.
Omit `--write-many-size` in both modes for a point-write comparison.
`--read-many-size N` does the same for reads. To compare direct reads with
opportunistic read batching, use the same read request size in `point` and
`batched-read` modes. Set `--write-many-size` in both runs to control fixture
creation independently of the measured read pattern.

## `[config]` and `[matrix]`

Workloads can optionally define a `[config]` section with any of the CLI
settings (`layout`, `mode`, `callers`, `read_concurrency`, `bulk_size`,
`write_many_size`, `read_many_size`, `batch_items`, `queue_capacity`,
`max_attempts`, `force_conflicts`, `trace_writes`, `db_dir`, `repetitions`).
CLI flags always override `[config]` (use `--no-force-conflicts` and
`--no-trace-writes` to turn off boolean settings enabled in `[config]`).

Workloads can also define a `[matrix]` section to sweep combinations of those
settings:

```toml
[config]
layout = "shared-file"
repetitions = 3

[matrix]
mode = ["point", "batched-write"]
callers = [8, 32]

[[matrix.exclude]]
mode = "point"
callers = 32

[[matrix.include]]
mode = "bulk"
bulk_size = 32
callers = 32
```

Axis arrays expand as a Cartesian product, `[[matrix.exclude]]` filters out
matching combinations, and `[[matrix.include]]` appends explicit combinations
(and can be used without axes). If a CLI flag is passed for a field that is
also a `[matrix]` axis, the CLI value pins that axis.

## Example workloads

| File | Purpose |
| --- | --- |
| [create-read.toml](workloads/stores/create-read.toml) | Measure creation from an empty store, then reads with 10% misses. |
| [mixed.toml](workloads/stores/mixed.toml) | Mix reads and hot-set increments with concurrent source and view creates. Compare shared and split files with this workload. |
| [hot-key.toml](workloads/stores/hot-key.toml) | Measure naturally overlapping CAS retries on one key. With `--force-conflicts`, the initial caller wave reads one revision before attempting its writes. The runner verifies that exactly one first attempt succeeds. Use the forced mode as a correctness check. |
| [create-race.toml](workloads/stores/create-race.toml) | Read planned and acknowledged keys while view records are being created. |

Results include initialization time, per-phase throughput, per-role and
operation latency percentiles, hits and misses, CAS attempts, conflicts and
rereads. Latency measures the logical operation through its last reply and
includes retries. Members of an explicit batch share their start time. The
phase clock includes client dispatch and response processing. Trace generation
and final state verification are outside it.

Native call counts are measured at the production store interface, below the
opportunistic wrappers. They count store calls and requested items. The runner
reports planned caller read and write requests separately from native calls and
CAS attempts. It checks the final payload and counter for every created key. A store error fails
the trial, since an uncertain write may already have committed.

## Runner script

Use [`benchmarks/scripts/run_stores.py`](scripts/run_stores.py) to build `stores`, run all
workloads (or a subset), format median + variance tables for throughput, `p50`,
and `p95` latency, and optionally save or compare against a baseline:

```sh
# Run all workloads in release mode
nix develop --command benchmarks/scripts/run_stores.py

# Run selected workloads, forward flags to stores, and save raw JSON
nix develop --command benchmarks/scripts/run_stores.py hot-key mixed --save results/base -- --repetitions 3 --layout memory

# Run and compare against a saved baseline
nix develop --command benchmarks/scripts/run_stores.py hot-key --save results/curr --baseline results/base -- --repetitions 3 --layout memory

# Compare two saved folders without re-running
nix develop --command benchmarks/scripts/run_stores.py --compare-only results/curr --baseline results/base
```

## Trace the write batcher

Add `--trace-writes` to a run using `--mode batched` or `--mode batched-write`.
For example:

```sh
nix develop --command cargo run --release --locked \
  --manifest-path benchmarks/Cargo.toml --bin stores -- \
  --workload benchmarks/workloads/stores/create-read.toml --mode batched-write \
  --callers 64 --batch-items 32 --trace-writes
```

The runner collects every write-batch span in memory with a trial-local
OpenTelemetry provider. Each phase's `write_trace` reports separate source and
view batch-size and queue-depth histograms, backend latency by batch size, and
dispatch, backend, reply-routing, and inter-call timings in milliseconds.
The inter-call gap runs from the previous backend return to the next backend
start in the same role and phase. Queue depth is sampled after collection and
includes any request carried to the next batch.

Spans are recorded during the trial. Aggregation and JSON output happen after the
write workers drain. Repeat without `--trace-writes` to measure the recording
overhead. The existing benchmark clocks still measure phase and caller latency.

## Ingestion benchmarks

The `ingestion` binary drives `Engine::ingest_change` / `Engine::ingest_changes`
end-to-end (catalog lookup, project resolution, `DemandWriter` CAS RMW, and
`DemandObserver` notifications) without resolution workers or view materializers.

```sh
nix develop --command benchmarks/scripts/run_ingestion.py
```

Workloads in `benchmarks/workloads/ingestion/` define `[projects]`, `[entities.*]`
(root types without `parent`, or 1-hop child types with `parent = "<Root>"`),
and `[[phases]]` using `distinct`, `uniform`, or `hot_set` patterns. Pass
`--save <dir>` and `--baseline <dir>` to `run_ingestion.py` to compare
throughput, latency percentiles, CAS conflicts, and write amplification across
configurations. Both `ingestion` and `pipeline` workloads support
`coalesce_demands` (`--coalesce-demands` / `--no-coalesce-demands`),
`coalescer_max_tracked_keys` (`--coalescer-max-tracked-keys`), and
`coalescer_max_wave_keys` (`--coalescer-max-wave-keys`) as `[config]`,
`[matrix]`, or CLI overrides, and the checked-in workloads include
`coalesce_demands = [false, true]` in `[matrix]` for side-by-side comparison.

## Pipeline benchmarks

The `pipeline` binary exercises the full `ingestion -> resolution -> materialization`
cycle using `BoundedHorizonCoordinator` (`DemandTaskCoordinator`) and in-process pull-first `ResolutionLease` /
`RefreshLease` workers, verifying after drain that every affected materialized
view in memory matches all emitted upstream events and that durable `ViewEntityState`
records are `Settled` past `max_ts`.

```sh
nix develop --command benchmarks/scripts/run_pipeline.py
```

Workloads live in `benchmarks/workloads/pipeline/`. Pass `--save <dir>` and
`--baseline <dir>` to compare throughput (`chg/s`, `res/s`, `ref/s`),
end-to-end freshness lag (`e2e p50/p95 ms`), `scan_pending` counts, CAS conflicts,
and coalescing ratio (`ref/chg`), including `coalesce_demands = [false, true]`
and the `coalescer_max_*` options.
