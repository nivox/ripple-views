# Ingestion data model

The models in [`src/model.rs`](../src/model.rs) separate source relationships,
static view dependency paths, source impact demand, and view refresh demand.
The library implements dependency building, path advancement, serializable
records, and SQLite entity state storage with optional batching. Route
derivation, ingestion execution, and worker protocols remain to be built.

## Source relationships and view definitions

`SourceRelationship` describes an intrinsic source dependency:

| Field | Meaning |
| --- | --- |
| `id` | Unique relationship role and resolver behavior identity |
| `owner_type` | Source type that owns or references related entities |
| `related_type` | Contributing source type |
| `recursive` | Repeat the current lookup on returned entities while also advancing the path |

Declaration follows owner to related entity; impact resolution goes from a
changed related entity to affected owners. For example:

```text
Declaration: Product --product-variants--> Variant --variant-prices--> Price
Impact:      Price   --variant-prices--> Variant --product-variants--> Product
```

There is no direction enum or separate resolver field. A worker selects its
impact resolver by relationship ID. Changing a relationship's meaning requires
a new ID. Multiple relationships may have the same endpoint types:
`product-selling-store` and `product-fulfillment-store` both declare Product to
Store, but resolve different affected Products from a Store change. Those lookups
must remain distinct, even if their implementations share code.

Recursion is defined on the relationship, so every view selecting that
relationship uses the same recursive behavior. A recursive resolver returns
immediate targets; the engine is responsible for repeating the lookup, rather
than expecting the resolver to return the transitive closure. Recursive
relationships must have identical owner and related types. Self relationships
with `recursive: false` remain single-hop. Omitted serialized flags default to
false. A relationship with immediate-only behavior can be defined under a
separate ID if both forms are needed.

`ViewDefinition` is global and static. Its ID identifies the view and materializer
behavior. `root_entity_type` identifies the source anchor: one output record per
root source entity, using its source ID. Its named paths select contributing
relationship paths; the root and every selected intermediate source type also contribute.
Stability period and maximum latency remain part of the definition; scheduling
is outside this implementation step.

This version supports source-anchored output keys. Independent or composite view
keys require an explicit identity mapping extension; listing more contributing
types alone does not provide that mapping. Definition versions, schema migrations,
and separate view contract fields are deferred.

## Building dependencies

`ViewDependencyBuilder` accepts explicitly named whole paths in impact order.
It validates the declared input, every intermediate type, and the final root.
Each resulting `ViewDependency` contains `id`, `input_type`, and `path`. The ID
is supplied by configuration and identifies the entire path, not an individual
node. No IDs are generated. Dependencies are sorted by ID for deterministic output.

```rust
use ripple_views::model::*;

let relationships = vec![
    SourceRelationship {
        id: "product-variants".into(),
        owner_type: "Product".into(),
        related_type: "Variant".into(),
        recursive: false,
    },
    SourceRelationship {
        id: "variant-prices".into(),
        owner_type: "Variant".into(),
        related_type: "Price".into(),
        recursive: false,
    },
    SourceRelationship {
        id: "product-selling-store".into(),
        owner_type: "Product".into(),
        related_type: "Store".into(),
        recursive: false,
    },
];

let dependencies = ViewDependencyBuilder::new("Product", &relationships)?
    .depends_on("Price", "prices", vec!["variant-prices", "product-variants"])?
    .depends_on("Store", "selling-store", vec!["product-selling-store"])?
    .build();

let everything = ViewDefinition {
    id: "products-everything".into(),
    root_entity_type: "Product".into(),
    dependencies,
    stability_period: 2,
    max_latency: 30,
};
```

This produces:

```text
prices:        Price --variant-prices--> Variant --product-variants--> Product
selling-store: Store --product-selling-store--> Product
```

Overlapping paths remain separate configured dependencies. Their relationship
lookups can still be shared at runtime. Dependency IDs must be unique within a
view and remain stable, with unchanged path meanings, while persisted demand
references them. The same ID can be reused in another view.

`new` returns an error for duplicate relationship IDs or recursive relationships
whose owner and related types differ. `depends_on` rejects
unknown IDs, an incorrect first input, disconnected intermediate types, a final
type different from the root, empty paths, duplicate dependency IDs, and repeated
relationship IDs within a path. Root-only views use `build()`
without any paths. The input type is intentionally explicit, so validation also
checks the caller's intended contribution. Relationship roles are never inferred
from endpoint types alone.

A relationship may appear in multiple different paths, but cannot occur twice
at different positions in one path: `(view_id, dependency_id, relationship_id)`
must identify exactly one stage. A recursive relationship repeats that same
stage on new source entities, preserving the same continuation key. It does not
insert another occurrence in the path or require another position token.

## Projects select global views

`Configuration.relationships` and `Configuration.views` contain global static
definitions. `Configuration.projects` contains project selections:

```rust
let project = Project {
    id: "shop".into(),
    views: std::collections::BTreeSet::from([
        "products-everything".into(),
        "products-price".into(),
        "products-store".into(),
    ]),
};
```

Projects reference view IDs rather than copying definitions. Dependency routes
can be derived once per global view, then selected for each project. The intended
configuration contract requires unique relationship, view, and project IDs,
valid project view references, and named dependency paths matching their view roots.
The builder validates its own registry and paths; a full configuration validator
and onboarding API are not implemented. Public structs and deserialization can
bypass the builder, so they do not establish configuration validity by themselves.
Runtime reconfiguration and disable/re-enable lifecycle fencing remain deferred.

## Durable identities and pending demand

| Model | Identity / contents |
| --- | --- |
| `EntityRef` | Source composite key `(project_id, entity_type, entity_id)` |
| `SourceEntityState` | Source identity, generation, metadata, pending impacts |
| `ViewEntityRef` | View composite key `(project_id, view_id, entity_id)` |
| `ViewEntityState` | View identity, generation, metadata, one pending refresh |

Neither identity serializes itself into a storage key. Backends own key encoding;
SQL adapters can use composite columns and memory stores can use the references
directly as map keys. Sources and views have separate identity domains.

`SourceEntityState.impacts` is keyed by `SourceRelationship.id`. One source entity
and one relationship ID identify a shared lookup. Each `ImpactDemand` has a map
from `ImpactContinuation` to pending `Bounds`. A continuation contains `view_id`
and `view_dependency_id`, referring to an explicitly named whole path. The
enclosing relationship ID identifies the current step within that path. No
remaining-path vector or generated node ID is stored in the demand record.
View ID alone is insufficient: one view may use different roles and paths.

Bounds remain separate per continuation. Updating one view's demand must not
expand another's bounds. For the same continuation, merge by minimum earliest
and maximum latest. A worker can share a lookup over the enclosing bounds, but
must retain the captured bounds and continuation responsibility for each route.
Sharing assumes a relationship's target lookup has the same meaning across views;
view-specific filtering is not part of a shared relationship operation.

`ViewDefinition::dependency(id)` locates the configured path.
`ViewDependency::advance(relationship_id)` returns `ImpactProgress::Resolve`
with the next relationship, or `ImpactProgress::Refresh` at the end. A relationship
not in the path is an error, not an implicit terminal step. Both continuation IDs
stay unchanged across hops; only the enclosing relationship map key changes.
`advance` describes only the forward progression of the path. To include
recursion, use `ViewDependency::expand(&relationship)`, which returns
`ImpactExpansion { repeat_relationship, next }`. For every returned target,
install demand for the optional repeated relationship and also apply `next`.
Both obligations keep their captured continuation IDs and original bounds.
A direct root-source change creates refresh demand for
the enabled views rooted there, as well as any relevant impact routes where that
source appears in another dependency position.

`ImpactDemand.continuations` uses structured Rust map keys. Its serialized form
is a sequence of `[continuation, bounds]` pairs so it round-trips through JSON.
Duplicate serialized keys are rejected rather than silently discarding demand.

All stored demand entries represent pending work. Remove completed continuations
and then empty impact entries. `SourceEntityState::has_pending()` checks the
impact map; empty lookup entries must not be retained. A view state has one
required `RefreshDemand`, so its existence represents pending refresh work.
Remove a fully satisfied view state instead of retaining historical coverage.

## Price to Variant to Product example

Assume these view dependencies:

| View | Named paths in impact order |
| --- | --- |
| `products-everything` | `prices: variant-prices / product-variants`, `selling-store: product-selling-store` |
| `products-price` | `prices: variant-prices / product-variants` |
| `products-store` | `selling-store: product-selling-store` |

A Price change at time 10 creates the following logical record. Notation below
is a readable snapshot rather than its exact JSON representation:

```text
Source Price/price7, project shop, generation price-g1
  impacts[variant-prices]:
    (products-everything, prices) -> [10,10]
    (products-price,      prices) -> [10,10]
```

One Price-to-Variant lookup serves both continuations. Suppose it returns
Variant/variant3. Merge the following target demand before settling the source:

```text
Source Variant/variant3, project shop, generation variant-g1
  impacts[product-variants]:
    (products-everything, prices) -> [10,10]
    (products-price,      prices) -> [10,10]
```

The continuation keys have not changed. Advancing `variant-prices` in each
view's `prices` path selected `product-variants` as the next lookup.

One Variant-to-Product lookup returns Product/product42. Advancing
`product-variants` in either path returns `Refresh`, so create or merge:

```text
View (shop, products-everything, product42): refresh=[10,10]
View (shop, products-price,      product42): refresh=[10,10]
```

No intermediate Product source record is required for these terminal paths.
The store-only view receives no demand. Existing records keep their generations;
new records get fresh generations. A Store impact arriving at time 14 can merge
the first view's bounds to `[10,14]` without changing the price-only view's bounds.
Multiple source types can converge on the same view identity.

The test `shared_price_variant_product_snapshots_preserve_scope_and_independent_bounds`
in [`tests/ingestion_model.rs`](../tests/ingestion_model.rs) constructs source and
view snapshots and checks independent bounds and serialization. It demonstrates
the model; it does not implement or exercise a runtime ingestion executor.

## Recursive Categories and Products

Define an immediate-children resolver and a Category-to-Product resolver:

```rust
let relationships = vec![
    SourceRelationship {
        id: "category-children".into(),
        owner_type: "Category".into(),
        related_type: "Category".into(),
        recursive: true,
    },
    SourceRelationship {
        id: "category-products".into(),
        owner_type: "Product".into(),
        related_type: "Category".into(),
        recursive: false,
    },
];

let product_dependencies = ViewDependencyBuilder::new("Product", &relationships)?
    .depends_on("Category", "direct-products", vec!["category-products"])?
    .depends_on(
        "Category", "descendant-products",
        vec!["category-children", "category-products"],
    )?
    .build();

let category_dependencies = ViewDependencyBuilder::new("Category", &relationships)?
    .depends_on("Category", "descendant-categories", vec!["category-children"])?
    .build();
```

For Category A changing at time 10, direct demand covers Products assigned to A.
The recursive lookup captures `descendant-products` and `descendant-categories`
continuations together. A is also the Category view root, so it gets direct
refresh demand. Suppose the shared `category-children` lookup returns child B:

```text
Source Category/B
  impacts[category-children]:
    (products,   descendant-products)   -> [10,10]
    (categories, descendant-categories) -> [10,10]
  impacts[category-products]:
    (products,   descendant-products)   -> [10,10]

View (shop, categories, B): refresh=[10,10]
```

On B, the repeated lookup finds B's children; the next Product lookup finds
Products assigned to B. The terminal Category path refreshes B while also
repeating on B. If B returns child C, the same expansion installs demand on C.
A lookup returning no children creates neither repeated nor advanced demand
from that lookup. Independent Product demand already installed on a leaf still
needs resolution.

Each source lookup can complete once all repeated and advanced target demands
are durable and its coverage is proven. It need not wait for all descendants
to finish. Captured bounds remain per continuation and lookup sharing remains
per source identity and relationship ID, including recursive lookups.

This contract assumes a finite acyclic instance hierarchy. The model's type
check permits self relationships; it does not prove instance-level acyclicity.
Cycle detection, deduplication of cyclic traversals, and the runtime executor
are not implemented. Changing recursion semantics requires changing the static
relationship meaning under a new ID, consistent with other resolver changes.

The test `recursive_relationship_repeats_and_advances_shared_continuations`
constructs the shared lookup's target snapshot for both views, including
independent bounds, repetition, next-hop demand, and terminal refresh.

## Completion, generations, and storage revisions

Original source time travels unchanged through resolution. `Timestamp` is a
caller-selected unsigned unit; arrivals and execution times do not replace it.
Bounds are inclusive and must satisfy `earliest <= latest`; public fields and
deserialization do not enforce this invariant.

Work captures generation, bounds, and continuation scope. Both resolution and
refresh completion require proven coverage of current demand, not merely the
same captured bounds. Resolution must durably propagate all claimed target
demand before source settlement. Unfinished pages do not prove completion.
Only covered continuations can be removed; concurrent uncovered bounds or routes
remain pending. Exact proof representation and partial-coverage handling belong
to the future worker protocol. Lookup sharing does not promise exactly-once
execution across failures or retries.

`generation` identifies a record instantiation, remains unchanged during updates,
and changes to a fresh, non-repeating value after deletion and recreation.
Runtime checks reject a result from another generation. This is separate from
optimistic locking: an adapter returns a storage-managed `revision_seq` or opaque
equivalent alongside the record, then conditionally writes against the token
read during reconciliation. No application-managed storage sequence is stored
in these domain models. Conflicts require rereading and recomputation; errors
never prove absence or rollback.

There are no retained pending revisions or historical freshness fields. A delayed
notification may recreate demand. A duplicate result can satisfy current demand
if it proves coverage for the same generation and route scope. Deleting and
recreating a record changes the generation, so results from the earlier record
cannot settle the new one.

Successful ingestion will mean required demand is durable. Single-record atomic
updates are sufficient; unrelated records do not require a shared transaction.
A future pending projection must be maintained atomically with source writes
and deletion. Model serialization itself provides neither durability nor CAS.

## Entity state stores

[`EntityStateStore<K, E>`](../src/store.rs) defines the shared storage contract.
`SourceEntityStore` uses `EntityRef` and `SourceEntityState`.
`ViewEntityStore` uses `ViewEntityRef` and `ViewEntityState`. The ingestion
controller can use separate backends or one backend that implements both traits.

Point and bulk reads are authoritative and return each record with its storage
revision. Bulk reads return unordered key and result pairs, including one entry
per input occurrence and `None` for confirmed absences. Conditional writes
create only on absence and replace or delete only on a matching revision.
Success confirms durability. Conflict confirms the precondition failed. Store
errors can leave the commit status uncertain.

Adapters implement both bulk methods using backend batching. Each bulk write
accepts at most one mutation per key. The result groups keys into successes,
conflicts, and store errors. A batch-level error guarantees no item was
attempted. Once any item may have been attempted, the adapter returns a grouped
outcome that preserves confirmed results and associates unresolved keys with
their errors. Atomicity applies per record.

### SQLite targets

[`SqliteEntityStore`](../src/sqlite/mod.rs) opens one database target. Build a
source store and a view store from the same handle to share a database, or
open a handle for each role to select separate files or in-memory databases.
Each builder initializes its own entity table and indexes. For example:

```rust
let db = SqliteEntityStore::open("state.sqlite").await?;
let source = db.source_builder().build().await?;
let view = db.view_builder().build().await?;
```

File targets use a read-only connection and a WAL writer configured with
`synchronous=FULL`. SQLite serializes writes to the same file. Writers to
separate files can overlap. Each in-memory target uses one private connection
for reads and writes, and its data lasts for the lifetime of its handles.

The adapter reads a set of keys per query and executes a nonempty bulk write
in one transaction. Persistent per-table revision counters fence stale writes across
deletion, recreation, and reopen. Each put updates the indexed pending timestamp
in the same conditional statement as the state and revision. The timestamp is
the earliest outstanding demand and is encoded as eight big-endian bytes to
preserve the full unsigned timestamp order. Each role indexes pending age across
all projects and within a project.

### Opportunistic batching

[`BatchedSourceEntityStore` and `BatchedViewEntityStore`](../src/batching/mod.rs)
wrap any implementation of the corresponding role. Read and write combining
can be enabled independently. Each enabled queue is bounded. Its worker
waits for one call and combines compatible calls already queued up to the
configured item limit. A larger explicit request runs on its own.

The read worker routes native bulk results by key and occurrence. If a
combined read fails, it splits the requests at caller boundaries and retries
the smaller read groups. The write worker combines disjoint keys and starts
the next batch when the next queued request overlaps. It sends each caller
its own outcome and surfaces uncertain writes for the caller to reconcile.

Once a write enters the queue it still runs if its caller drops the reply.
`shutdown` closes intake and waits for accepted queued work to finish. The
wrappers have independent queues for each role and use the connection layout
of the underlying stores.

## Differences from the prototype and open decisions

The prototype combined source impact and view refresh demand under one source
identity. This design separates those records and adds explicit role-aware view
dependencies while retaining shared source-to-source resolution.

Source identity omits the prototype's source namespace and project incarnation.
Equal project/type/ID values from different source namespaces therefore collide;
project reuse has no registration-generation fence against old notifications.
Record generations do not restore that upstream isolation. Namespace mapping
and project reuse need explicit policies before those use cases are supported.

`Metadata` remains a string-to-JSON map of optional worker hints. Correctness must
not depend on a hint being present. The prototype's additive string-set union is
not applicable: JSON conflict handling, out-of-order merging, and size limits
remain open. Task ownership, execution journals, scheduling, and worker transports
remain outside this model implementation.
