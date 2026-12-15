# Ripple Views

**Ripple Views** is a lightweight coordination engine for keeping **materialized views**—such as search indexes, denormalized documents, caches, or local JSON files—fresh as upstream data changes across connected entities.

Instead of mirroring your business data or locking you into a specific database, Ripple Views accepts lightweight change notifications, traces how updates ripple across entity relationships (for example, `Price -> Variant -> Product`), coalesces bursts of edits, and dispatches batched refresh jobs to your own workers—guaranteeing freshness without redundant recomputation. You bring your own data-fetching and materialization logic using either a ready-to-run **LuaJIT script worker** or the **Rust Worker SDK**.

## Why

Modern applications rarely serve reads directly from normalized source tables or multiple microservices. Instead, they rely on denormalized read views—like an e-commerce search index joining products, variants, and prices, or live market summaries—so reads stay fast and decoupled.

Keeping those views accurate incrementally is deceptively hard:

- **Multi-hop fan-out ("the ripple effect"):** A single edit to a leaf entity—or to a node in a recursive hierarchy like nested categories—can affect many parent views several relationships away.
- **Update storms and diamond paths:** Bursts of rapid edits, or a change reaching the same view through multiple paths, waste compute and overload destination stores when every event triggers an immediate rebuild.
- **Out-of-order and concurrent changes:** Notifications arrive late, out of order, or while a refresh is already running. Naive job queues risk dropping recent edits or overwriting fresh outputs with stale data.
- **View lifecycle operations:** Onboarding new projects, backfilling a view from scratch, migrating to a new destination index without downtime, and cleaning up retired views all require careful orchestration.
- **Heavyweight alternatives:** Traditional CDC and streaming engines often mirror full source tables inside the sync layer and couple you to specific databases or query languages.

Ripple Views focuses strictly on **coordination**. It stores only compact change-tracking and freshness metadata—never your business records—leaving you free to read from any upstream source and write to any destination.

## What

From a user's perspective, a Ripple Views deployment consists of five pieces:

```mermaid
flowchart LR
    Catalog["Catalog Config (Types, Relationships, Views)"] -.->|Loaded at startup| Server
    Producers["Upstream Change Producers"] -->|HTTP: Change notifications| Server
    Operator["Operator / Admin"] -->|HTTP: Projects & view lifecycle| Server

    Server["Ripple Views Server"]

    Server <-->|gRPC: Resolve & Refresh batches| DemandWorkers["Demand Workers (Resolvers & Materializers)"]
    Server <-->|gRPC: Init, Backfill & Reclaim| LifecycleWorkers["Lifecycle Workers"]

    DemandWorkers -->|Query links & source data| Sources[("Upstream Sources (DBs, APIs)")]
    DemandWorkers -->|Write updated views| Destinations[("View Destinations (Search, Caches, Files)")]
    LifecycleWorkers -.->|Read for backfill| Sources
    LifecycleWorkers -->|Provision, backfill & reclaim| Destinations
```

1. **Catalog Configuration:** Static JSON files declaring your source entity types, relationships (including optional recursive self-relationships), and views (root entity type, contributing dependency paths, and refresh timing controls).
2. **Upstream Change Producers:** Your services, database change streams, or webhooks sending lightweight change notifications (`project_id`, `entity_type`, `entity_id`, and source `changed_at` timestamp) over HTTP.
3. **Ripple Views Server (`ripple-views-server`):** The central coordinator. It durably tracks pending work, propagates impact along configured paths, coalesces bursts, manages multi-tenant projects and view lifecycles via HTTP, and dispatches batched tasks to workers over gRPC.
4. **External Workers:** Stateless processes you run—either with the built-in **LuaJIT worker** (`ripple-views-lua-worker`) or a custom binary using the **Rust Worker SDK**—implementing up to three focused jobs:
   - **Resolvers:** Given changed entities and a relationship, return which owner entities are affected.
   - **Materializers (Refreshers):** Given root entity IDs that need updating, fetch the latest upstream data and write the updated view to the destination.
   - **Lifecycle Workers:** Handle one-off setup, initial backfills, and teardown when view instances are enabled, migrated, or disabled.
5. **Your Sources & Destinations:** Your existing databases, APIs, search engines, caches, or files. Ripple Views never connects to them directly—only your workers do.

### How a change flows through the system

1. **Notify:** A `Price` changes in your upstream database, and your producer sends a lightweight change notification to the server with the change's original timestamp.
2. **Resolve:** The server dispatches a batched lookup to a **Resolver** worker to find which `Variant`s reference that `Price`, and then which `Product`s own those `Variant`s.
3. **Coalesce:** The server records refresh demand on each affected `Product`, coalescing rapid bursts of edits into a single scheduled refresh.
4. **Materialize:** A **Materializer** worker fetches the latest data for the affected `Product`s from your upstream sources, writes the updated documents to your destination, and reports the freshness boundary it observed.

## How

Ripple Views is built on a small set of principles and explicit contracts that guarantee correctness and efficiency without mirroring your data.

### Core principles

- **Metadata-only coordination:** The server stores only compact demand bounds and freshness watermarks—never business payloads. Optional event metadata is strictly a performance hint; workers must always be able to produce complete results from upstream sources alone.
- **Event-time tracking & exclusive freshness:** Original upstream timestamps travel unchanged across every propagation hop. A change at time `T` is settled only once a worker confirms its reads observed a state strictly newer than `T` (`covered_through > T`), preventing missed concurrent updates even with coarse timestamps and converging safely under out-of-order delivery.
- **Burst coalescing with bounded staleness:** Impact resolution runs immediately so changes propagate without artificial delay, while view refreshes wait briefly to batch rapid bursts (`stability_period`) without exceeding a maximum staleness budget (`max_latency`). Shared relationship lookups also serve multiple dependent views in one worker call.
- **No lost work, deduplication & cycle termination:** Incoming changes are persisted before acknowledging callers, and downstream targets are saved before settling an upstream lookup. Retaining recent freshness watermarks suppresses redundant work from duplicate or late events, diamond dependency paths, and accidental cycles in recursive relationships.
- **Zero-downtime view lifecycles:** Each project can run named view instances (such as `main` or `ab-test`). Live migrations provision a new destination, backfill it while tracking live changes, cut over, and reclaim the old destination without dropping updates.
- **Resilience & bounded memory:** Per-entity optimistic concurrency avoids cross-entity locks, failing relationships or views back off independently with circuit breakers so they cannot stall healthy work, and a bounded in-memory scheduling horizon keeps large backlogs safely on disk without starving older updates.

### Key assumptions

- **Read-after-event visibility:** Once a mutation is emitted at timestamp `T` (and source time advances past `T`), upstream queries from workers can already observe it.
- **Complete unlink visibility:** When a link between entities is removed or moved, the upstream source either exposes soft-deleted/historical links or emits a change event for the affected owner so live-state resolvers never miss removals.
- **Conservative freshness & ordered writes:** Workers report `covered_through` as the earliest read boundary across all contributing queries and use conditional/versioned writes at the destination so a delayed worker cannot overwrite fresher output.
- **Idempotent lifecycle hooks & unique project IDs:** Lifecycle tasks (`Initialize`, `Backfill`, `Reclaim`) are safe to retry, and retired project IDs are not reused.

### Further reading

- [System Design, Assumptions & Invariants](docs/design.md) — freshness semantics, cycle termination, coalescing, and scheduling invariants.
- [Ingestion & Domain Model](docs/ingestion-model.md) — relationships, recursive paths, view definitions, and project selections.
- [Workers: Rust SDK & LuaJIT Worker](docs/workers.md) — building resolvers, materializers, and lifecycle handlers.
- [API & Wire Contracts](docs/api.md) — HTTP ingestion/control-plane endpoints and gRPC worker protocols.
- [Entity State Storage](docs/storage.md) — durable SQLite storage, optimistic concurrency, and opportunistic batching.
- [Distributed Architecture](docs/distributed-architecture.md) — single-instance design today and the target multi-instance topology.

## Examples

Two complete, runnable end-to-end examples are included in `examples/`:

- **Coinbase Exchange → Local JSON Files ([`examples/coinbase-files/`](examples/coinbase-files/README.md))** — **Zero Docker, zero databases.** Streams live Coinbase Exchange market ticks through multi-hop dependencies (`AnchorPair -> QuoteCurrency -> TradingPair -> Asset`), coalesces high-frequency bursts, and writes version-checked atomic JSON files using the LuaJIT worker. Fastest way to see Ripple Views in action.
- **MongoDB → Elasticsearch ([`examples/mongo-es/`](examples/mongo-es/README.md))** — **Full Docker Compose stack.** Maintains an e-commerce `Product -> Variant -> Price` catalog from MongoDB to Elasticsearch using a LuaJIT worker (`lua-mongo`), complete with a multi-project load simulator and an end-to-end consistency verifier.

## Development

Run workspace checks and tests through the Nix development shell:

```sh
nix develop --command cargo check --workspace --locked
nix develop --command cargo test --workspace --locked
nix develop --command cargo fmt --all -- --check
nix develop --command cargo clippy --workspace --all-targets --locked -- -D warnings
```

See the [Documentation Index](docs/README.md) for architecture notes and [Benchmarks](benchmarks/README.md) for performance suites.
