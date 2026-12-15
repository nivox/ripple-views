# Ripple Views Workers: Rust SDK & LuaJIT Worker

Ripple Views delegates upstream relationship lookups, view materialization, and incarnation lifecycle management to external workers communicating over gRPC (`DemandWorkerService` and `LifecycleWorkerService`; see [`api.md`](api.md)).

This repository provides three crates for building and running workers:

- **`ripple-views-types`** ([`crates/ripple-views-types/`](../crates/ripple-views-types/)): minimal, transport-neutral value types (`Timestamp`, `WallTime`, `Bounds`, `EntityRef`, `ViewEntityRef`, `ImpactContinuation`, `Metadata`, `ViewCoverage`) shared between the engine and the worker SDK without leaking storage or server internals.
- **`ripple-views-worker-sdk`** ([`crates/ripple-views-worker-sdk/`](../crates/ripple-views-worker-sdk/)): Rust SDK managing all gRPC wire mechanics behind batch-first traits.
- **`ripple-views-lua-worker`** ([`crates/ripple-views-lua-worker/`](../crates/ripple-views-lua-worker/)): LuaJIT-powered worker binary built on top of `ripple-views-worker-sdk`.

---

## 1. Rust Worker SDK (`ripple-views-worker-sdk`)

### Protocol Guarantees Handled Automatically

- **Auth:** Optional `authorization: Bearer <token>` interceptor validated eagerly at startup.
- **Demand streams (`ResolveStream`, `RefreshStream`):**
  - Sends `Configure` handshake before awaiting stream response headers, reconnects with exponential backoff, and supports multiple scheduler endpoints.
  - Pipelines `PullWork` requests up to `concurrency` and runs automatic background `StreamHeartbeat` timers per active lease.
  - Enforces **target-before-source** durability on `ResolutionContext`: `emit_targets` / `apply_targets` / `flush_targets` strictly await `TargetsApplied` before sending `SettleResolution`.
  - Handles `StreamDrain` and graceful shutdown (neutrally releasing any unfinished leases via empty `Settle` rather than dropping the stream with active leases).
- **Lifecycle polling (`LifecycleWorkerService`):**
  - Bounded long-poll `Acquire` loop with background `Heartbeat`, `cancel_requested` propagation, `Initialize` destination validation, and **in-memory `Reattach`** across control-plane restarts.
- **Exclusive freshness helper:** `ctx.capture_freshness().await?` returns an epoch-millisecond timestamp strictly greater than `batch.max_latest_ms()`, satisfying `covered_through > latest`.

### Traits & Shared-Stream Routers

Implement one or more batch-first traits:

- `Resolver::resolve(&self, batch: ResolutionBatch, ctx: &ResolutionContext) -> Result<BatchOutcome<EntityRef>, WorkerError>`
- `Refresher::refresh(&self, batch: RefreshBatch, ctx: &RefreshContext) -> Result<BatchOutcome<ViewEntityRef>, WorkerError>`
- `LifecycleHandler::{initialize, backfill, reclaim}`

To multiplex multiple relationships or views over a single stream, compose handlers with `ResolverRouter`, `RefreshRouter`, or `LifecycleRouter` and register them on `WorkerRuntime::builder(config)`.

---

## 2. LuaJIT Worker (`ripple-views-lua-worker`)

`ripple-views-lua-worker` embeds vendored LuaJIT (`mlua`) and executes user-provided Lua scripts on top of `ripple-views-worker-sdk`.

### Execution Model & Native C Modules

- **Dedicated OS thread per LuaJIT VM:** Each VM runs on its own OS thread, so blocking C modules (such as [`lua-mongo`](https://github.com/neoxic/lua-mongo)) or LuaJIT `ffi` calls never stall Tokio's gRPC streams or lease heartbeats.
- **Unrestricted by default:** Standard LuaJIT libraries, `ffi`, and dynamic C modules loaded via `require(...)` are enabled. On Linux/macOS, the binary exports Lua C API symbols (`-rdynamic` / `-Wl,-export_dynamic`) and respects `worker.lua_path` / `worker.lua_cpath`.
- **Shared streams & opt-in bulkheads:**
  - All `ripple.resolver(...)` registrations with compatible `(pool, project_ids, max_batch_size, concurrency)` automatically share **one** `ResolveStream` and **one** VM pool (sized to `concurrency`), dispatching by `batch.relationship_id`.
  - Same for `ripple.refresher(...)` (dispatched by `batch.view_id`) and `ripple.lifecycle(...)` (always isolated from demand pools, grouped by allowed task kinds so views with partial hooks never claim unsupported tasks).
  - Pass `{ pool = "heavy", concurrency = 2, max_batch_size = 16 }` on any registration to isolate it into its own stream and VM pool.

### Lua Registration API (`require("ripple")`)

- `ripple.on_init(function(info) ... end)` — runs once per VM thread at startup (`info = { role, pool }`).
- `ripple.resolver(id_or_opts, [opts], handler_fn)` — supports named functions, single ID, or `{ relationship_ids = {...}, project_ids = {...}, max_batch_size = N, concurrency = N, pool = "..." }`.
- `ripple.refresher(view_id_or_opts, [opts], handler_fn)`
- `ripple.lifecycle(view_id_or_opts, [opts], { initialize = fn?, backfill = fn?, reclaim = fn? })`

### Built-In Host Modules (Global & `require(...)`)

- **`http`**: `http.request(opts)`, `http.get/post/put/patch/delete(url, opts?)`, and `http.batch(requests, { concurrency = N })` (concurrent Tokio execution returning ordered response tables `{ status, ok, headers, body, json() }`).
- **`env`**: `env.get(name, default?)`, `env.require(name)`.
- **`json`**: `json.encode(val)`, `json.decode(str)`, `json.array(tbl?)`, `json.null`.
- **`log`**: `log.trace/debug/info/warn/error(msg, fields?)` bridged to Rust `tracing`.
- **`ctx`**:
  - Resolution: `ctx:capture_freshness()`, `ctx:emit_targets(source_entity_id, target_ids)`, `ctx:flush_targets()`, `ctx:is_cancelled()`.
  - Refresh: `ctx:capture_freshness()`, `ctx:is_cancelled()`.
  - Lifecycle: `ctx:checkpoint(table)`, `ctx:checkpoint_destination(dest)`, `ctx:is_cancelled()`.

### Handler Return Contracts

- **Resolver / Refresher:**
  - Uniform success: `return { covered_through_ms = ts }`
  - Mixed settlement: `return { completions = { [entity_id] = ts }, failures = { [entity_id] = "error" } }` (omitted IDs are released neutrally)
  - Throwing `error("...")` fails all items in the batch.
- **Lifecycle:**
  - `initialize`: `return { destination = dest }` (or `return dest`)
  - `backfill` / `reclaim`: return `nil` on success; `error("...")` records failure.

See [`examples/mongo-es/`](../examples/mongo-es/README.md) (MongoDB + `lua-mongo` + Elasticsearch) and [`examples/coinbase-files/`](../examples/coinbase-files/README.md) (zero-Docker live Coinbase Exchange → local JSON files) for complete runnable configurations and Lua scripts.
