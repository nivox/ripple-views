# Ripple Views API & Wire Contracts

This document specifies the external gRPC and REST wire contracts exposed by `ripple-views-server`.

---

## 1. Common Contracts

- **Epoch-millisecond timestamps:** All external timestamps (`*_ms` in gRPC, `changed_at` in REST, and `ViewDefinition.stability_period` / `max_latency` in static `views.json`) are unsigned 64-bit **epoch milliseconds** (`u64`), matching `WallClockSourceClock::millis` and `SystemWallClock`.
- **Optional role-scoped Bearer authentication:**
  - `admin_tokens`: protects control-plane and diagnostics REST endpoints.
  - `ingest_tokens`: protects `POST /v1/changes`.
  - `worker_tokens`: protects external gRPC services (`DemandWorkerService` and `LifecycleWorkerService`) via `authorization: Bearer <token>` metadata.
  - Omitting a token list (`None`) disables authentication for that role. Explicitly configuring an empty token list (`[]`) fails fast at server startup.
  - `/healthz` and `/readyz` are always unauthenticated.

---

## 2. External Worker gRPC Services (`ripple.v1`)

Protobuf schemas live in [`crates/ripple-views-proto/proto/ripple/v1/`](../crates/ripple-views-proto/proto/ripple/v1/).

### 2.1 `DemandWorkerService` (`scheduler` role)

Bidirectional streaming RPCs for pull-based impact resolvers (`ResolveStream`) and view materializers (`RefreshStream`):

1. **Handshake (`Configure`):** The first worker message on the stream must be `ResolveConfigure` / `RefreshConfigure` advertising optional `project_ids`, `relationship_ids` / `view_ids` (empty = wildcard), and `max_batch_size`. Missing or duplicate `Configure` fails the stream with `INVALID_ARGUMENT`.
2. **Worker-driven long-poll `PullWork`:**
   - The scheduler tracks zero worker credit or capacity state.
   - Each `PullWork { request_id, wait_timeout_ms }` long-polls for **one** compatible batch (clamped to server config caps) and replies `ResolveAssigned { request_id, batch }` / `RefreshAssigned { request_id, batch }` (`batch = None` if `wait_timeout_ms` elapses).
   - Workers that want multi-batch concurrency pipeline concurrent `PullWork` requests (bounded by a configurable per-stream concurrency cap and active-lease cap).
3. **Target-before-source durability (`ResolveStream` `ApplyResolutionTargets`):**
   - Workers stream lean `ResolutionTargetPage { source_entity_id, target_entity_ids }` pages; the server populates `project_id`, `entity_type`, `relationship_id`, and captured `continuations`/`bounds` authoritatively from the active `ResolutionLease`.
   - `ApplyResolutionTargets` **implicitly resets the lease's watchdog timer** alongside explicit `StreamHeartbeat`.
   - The server replies `TargetsApplied { lease_id, request_id }` strictly after durable persistence succeeds. Workers must wait for all `TargetsApplied` acks before sending `SettleResolution`.
   - If `ApplyResolutionTargets` fails (e.g., invalid `source_entity_id` or transient store error), the server replies `StreamError { lease_id, request_id, code, message }` and keeps the lease active so the worker may retry or fail the item in `SettleResolution`.
4. **Mixed Settlement (`SettleResolution` / `SettleRefresh`):**
   - Accepts both `completions` (`covered_through_ms`) and `failures` (`last_error`) in one message; items omitted from both are released neutrally back to `PendingIndex`; unknown keys are ignored; duplicate or overlapping keys are rejected.
   - **Lease release on `Settle` error:** Removing the lease before settlement means any `Settle` failure (validation or store error) releases/abandons the lease and emits `StreamError`. Workers must **not** retry `Settle` with the same `lease_id`.
5. **Watchdog, Disconnect & `Drain` Semantics:**
   - **Watchdog timeout:** If a lease exceeds `lease_timeout_ms` without `StreamHeartbeat` or `ApplyResolutionTargets`, the server records durable failure (`lease.fail(all_items, "lease timeout")`) applying `RetryPolicy` backoff + `GroupCircuitBreaker`, and emits `StreamError`.
   - **Unexpected worker disconnect:** If a worker closes/drops the stream while active leases remain, the server records durable failure (`lease.fail(all_items, "worker disconnected")`) on each remaining lease to prevent poison-pill OOM-kill storms. Graceful workers stop sending `PullWork`, settle in-flight leases, and disconnect with 0 active leases.
   - **Server-initiated `Drain` / shutdown:** The server emits `StreamDrain { reason, grace_period_ms }`, stops accepting new `PullWork` requests, waits up to `grace_period_ms` for in-flight leases to settle, and neutrally releases any remaining leases via `Drop::abandon()` (recording no false failures).

### 2.2 `LifecycleWorkerService` (`control-plane` role)

Unary RPCs for **external** incarnation-scoped tasks only (`InitializeViewIncarnation`, `BackfillViewIncarnation`, `ReclaimViewIncarnation`). Internal housekeeper cleanup tasks (`CleanupViewIncarnationEntities`, `CleanupProjectEntities`) are excluded from this contract and rejected if ever referenced.

- **`Acquire(AcquireLifecycleRequest) -> LifecycleClaimResponse`:** Bounded long-poll using `wait_timeout_ms` (clamped to server config), returning `claim: None` on timeout. Cancelled RPCs immediately abandon any raced claim.
- **`Reattach(ReattachLifecycleRequest) -> LifecycleClaimResponse`:** Reattaches a surviving worker to its `Running` lease across control-plane or worker restarts within `reattach_grace`.
- **`Heartbeat(HeartbeatLifecycleRequest) -> HeartbeatLifecycleResponse`:** Renews `lease_expires_at_ms`, optionally persists `checkpoint_json` (for `Initialize`, workers should persist `{"destination":"<non-empty>"}` before provisioning external resources), and returns `cancel_requested`.
- **`Complete(CompleteLifecycleRequest) -> CompleteLifecycleResponse`:** Marks the task `Completed`. For `InitializeViewIncarnation`, `output_json` must be `{"destination":"<non-empty string>"}`; malformed output is rejected with `INVALID_ARGUMENT` while keeping the lease `Running`.
- **`Fail(FailLifecycleRequest) -> FailLifecycleResponse`:** Records failure backoff and optional `checkpoint_json` (transitions directly to `Cancelled` if `cancel_requested` is set).
- **`Abandon(AbandonLifecycleRequest) -> AbandonLifecycleResponse`:** Neutrally releases the lease back to `Pending` (or `Cancelled` if `cancel_requested` is set).

**gRPC Status Mapping:**
- `LifecycleError::LeaseLost` → `FAILED_PRECONDITION`
- `LifecycleError::CheckpointTooLarge` / `LifecycleError::InvalidOutput` / malformed JSON / invalid key → `INVALID_ARGUMENT`
- Missing/invalid `worker_tokens` → `UNAUTHENTICATED`
- `LifecycleError::Shutdown` → `UNAVAILABLE`
- `LifecycleError::Store` / internal errors → `INTERNAL` / `UNAVAILABLE`

---

## 3. Control-Plane & Operational REST API

All REST errors return a uniform JSON envelope: `{ "error": { "code": "<string>", "message": "<string>" } }`.

### 3.1 Project & View-Instance Lifecycle (`control-plane` sub-router, `admin_tokens`)

- **`GET /v1/projects?limit=&after=`** — Sorted keyset-paginated list of projects (including `Deleting` projects). Default `limit = 100` (clamped `1..=1000`). Returns `200 OK`: `{ "projects": [Project], "next_after"?: "<project_id>" }`.
- **`POST /v1/projects`** — Create an empty project (`{ "project_id": "<non-empty>" }`). Returns `201 Created` `{ "project": Project }`, `400 Bad Request` if empty, or `409 Conflict` if already exists.
- **`GET /v1/projects/{project_id}`** — Fetch project configuration and view-instance states (including `status: "deleting"`). Returns `200 OK` `{ "project": Project }` or `404 Not Found`.
- **`DELETE /v1/projects/{project_id}`** — Mark project `Deleting` to trigger `CleanupProjectEntities` and hard-deletion. Returns `202 Accepted` `{ "project": Project }` (idempotent if already `Deleting`), `409 Conflict` if any non-`Disabled` view instance remains, or `404 Not Found` if absent.
- **`POST /v1/projects/{project_id}/views/{view_id}/instances/{instance_id}/enable`** — Enable a view instance (`Disabled`/absent → `Active(Initializing)`). Returns `202 Accepted` `{ "project": Project }`, `400 Bad Request` on unknown view/empty ID, `404 Not Found` on missing project, or `409 Conflict` if already active/transitioning/deleting.
- **`POST /v1/projects/{project_id}/views/{view_id}/instances/{instance_id}/migrate`** — Start live migration (`Active(Ready)` → `Migrating`). Returns `202 Accepted` `{ "project": Project }` or `409 Conflict` unless `Active(Ready)`.
- **`POST /v1/projects/{project_id}/views/{view_id}/instances/{instance_id}/disable`** — Disable a view instance (`Active`/`Migrating`/`FinalizingMigration` → `Disabling`). Returns `202 Accepted` on transition or if already `Disabling`, and `200 OK` if already absent/`Disabled`. Finished `Disabling` instances are automatically removed from `Project.views`.
- **`GET /v1/lifecycle/tasks?project_id=&kind=&status=&limit=`** — Inspect external and internal lifecycle task records (`{ "tasks": [LifecycleTaskRecord] }`).

### 3.2 Authoritative Catalog (Read-Only, `control-plane` sub-router, `admin_tokens`)

- **`GET /v1/catalog`** — Full `CatalogSnapshot` (`epoch`, `source_types`, `relationships`, `views`).
- **`GET /v1/catalog/source-types`** — `{ "epoch", "source_types" }`.
- **`GET /v1/catalog/relationships`** — `{ "epoch", "relationships" }`.
- **`GET /v1/catalog/views`** — `{ "epoch", "views" }`.

### 3.3 Diagnostics & Operational Endpoints

- **`GET /v1/projects/{project_id}/failed?view_id=&limit=`** (`scheduler` sub-router, `admin_tokens`) — Returns failed source and view entities hydrated with `FailureState` (`consecutive_failures`, `retry_after`, `last_error`), `eligible_at`, and `pending_since`: `{ "sources": [...], "views": [...] }`. When `view_id` is specified, `sources` is empty and `views` is filtered to that `view_id`.
- **`GET /v1/stats`** (`admin_tokens`) — Aggregated `{ "lifecycle": LifecycleCoordinatorStats, "demand": DemandTaskCoordinatorStats, "index": BoundedHorizonIndexStats }`.
- **`GET /healthz`**, **`GET /readyz`** (unauthenticated) — Returns `200 OK` `{ "status": "ok" }`.

---

## 4. Change Ingestion REST API (`ingestor` sub-router, `ingest_tokens`)

- **`POST /v1/changes`** — Ingest a single- or multi-project batch of upstream source changes:
  ```json
  {
    "changes": [
      {
        "project_id": "shop",
        "entity_type": "Price",
        "entity_id": "price-7",
        "changed_at": 1734115200000,
        "metadata": { "region": "eu" }
      }
    ]
  }
  ```
- **Validation & auth:**
  - Protected by optional `ingest_tokens` (`401 Unauthorized` when configured and missing/invalid; independent of `admin_tokens`).
  - `changed_at` is **required** (`u64` epoch milliseconds); missing/invalid `changed_at`, malformed JSON, or empty `project_id` / `entity_type` / `entity_id` return `400 Bad Request`.
  - `metadata` is optional (defaults to empty object).
  - Batches exceeding `ingest.max_batch_size` return `413 Payload Too Large`.
- **Two-signal durability semantics:**
  - Returns `200 OK` `{ "accepted": N }` **strictly after** all valid active routes are durably persisted in `SourceEntityStore` / `ViewEntityStore` (immediately notifying `scheduler` via `DemandObserver`).
  - Unknown projects, inactive/disabled views, and non-contributing entity types succeed cleanly (`200 OK`, no-op) while non-fatal diagnostics are emitted out-of-band via `EntityDiagnosticReporter`.
  - Store/config-store durability failures return `503 Service Unavailable` so upstream callers retry.

---

## 5. End-to-End Workflow Summary

1. **Onboard view instance:** `POST /v1/projects` → `POST /v1/projects/{id}/views/{view}/instances/{inst}/enable` → external lifecycle worker runs `Acquire` → `Heartbeat({"destination": "..."})` → `Complete({"destination": "..."})` (`Initialize`) → `Acquire` → `Complete` (`Backfill`) → instance reaches `Ready`.
2. **Ingest & materialize:** `POST /v1/changes` (epoch-ms `changed_at`) → resolver opens `ResolveStream` (`Configure`, `PullWork`, `ApplyResolutionTargets` → `TargetsApplied`, `SettleResolution`) → materializer opens `RefreshStream` (`Configure`, `PullWork`, `SettleRefresh`) → `housekeeper` evicts expired settled rows via TTL sweep.
3. **Migrate, disable & delete:** `migrate` → `Initialize`/`Backfill` target → `FinalizingMigration` runs external `Reclaim` in parallel with `housekeeper` `CleanupViewIncarnationEntities` → `Active(Ready, target)`. `disable` runs `Reclaim` + `CleanupViewIncarnationEntities` and removes the instance from `Project.views`. `DELETE /v1/projects/{id}` runs `housekeeper` `CleanupProjectEntities` and hard-deletes the project.
