# Storage cache profiles

`cache::ProfiledStore` is a storage wrapper supporting registered, bounded,
disposable in-memory cache profiles. Components implement `CacheProfile` and
register an `Arc` plus `CacheOptions`, receiving a typed `CacheHandle`. Handles
belong to one wrapper; using a handle with another wrapper fails. Dropping the
last handle unregisters the profile after any in-flight population finishes.
There are at most 64 registrations per wrapper.

## Profile and operation interface

A profile defines `retain`, `rank`, optional `observed`/`invalidated` callbacks,
and its population scope (`AllRecords`, the default, or `Pending`). Lower numeric
ranks sort first, with entity-key ties. A retained record with no rank is dormant:
it can support cached point reads and later reconsideration, but is not returned
by ranked scans and is evicted before selectable records. Callbacks run under
short cache locks and must not perform I/O or re-enter storage.

`ProfiledStore` implements `CoordinationStore`. Ordinary `get`/`multi_get`, CAS,
delete and key scans preserve their authoritative contracts while feeding read
observations, committed replacements and invalidations to registered profiles.
Conflicts, uncertain acknowledgements and malformed batch acknowledgement counts
invalidate affected hints. In-flight read/write fences prevent delayed local
observations from replacing records changed by overlapping local mutations.
Each fence tracks at most 16384 changed identities; overflow discards its hints
and makes a population pass retry rather than claim successful completion.

`get_with_profile(entity, handle, ReadFreshness)` allows a caller to request an
authoritative or cached read. Cached misses read through. `scan_with_profile`
returns records in profile-rank order, using a `PendingAge` cursor for the numeric
rank and entity key. It returns the oldest known records rather than requiring a
complete globally oldest prefix. Requests exceeding record capacity, or short
results from a truncated byte/record-bounded view, fall through to a finite
storage scan with the same profile ranking. An empty nontruncated cache remains
an advisory empty result, not an authoritative absence check.

Profiles can receive component-specific signals through their own implementation;
`CacheHandle::refresh` re-evaluates retained records after signals change. The
storage wrapper handles read/write observation, bounded retention and fallback;
it does not infer component ownership. `CacheHandle::notifications` reports
population changes to selectable records so a component can reconsider work.

Budgets default to 1024 records and 8 MiB per profile, with supported maxima of
16384 records and 64 MiB. Bytes measure serialized retained records, not process
RSS; indexes and bounded in-flight fences add memory overhead. Oversized records
are not retained and remain accessible through storage fallback.

## Population and age-ordered discovery

Independent background population runs after registration, waiting 100 ms by
default between complete passes (configurable from 1 ms to 60 s). First use also
awaits initial population. A pass reads at most 256 records per page, yields
between pages, and uses a captured upper entity-key fence to finish even when
new greater keys keep arriving. Cache hits do not defer this work. Population
errors are counted and retried; initial population errors propagate to the caller.
External deletion or settlement is repaired by removing unchanged cached records
not encountered during a successful pass. Newer concurrent observations survive.

`CoordinationStore::scan_pending_by_age` adds age-ordered discovery alongside
existing key scans, using `(bounds.earliest, entity_key)` across pending impact
and refresh slots. Its portable implementation walks a finite pending-key range
and retains at most the requested result count; it is not a new durable age index.
SQLite implements native `scan_upper_bound` and `pending_scan_upper_bound` maximum
queries without a schema change. The portable upper-bound fallbacks themselves
walk to exhaustion; adapters exposed to continuously growing key tails should
provide native upper-bound queries for the finite-pass guarantee.

The cache synchronization guarantee is **oldest known, best effort**: an older
matching record may exist outside the cache, but a record that remains pending
and matching throughout the next complete population pass is surfaced by that
pass. A pass may span multiple bounded pages. Surfacing means observing and
evaluating the record for retention; bounded capacity does not promise retention
of every matching record or immediate task admission. Concurrently arriving or
changing records may require a later pass. Cache state introduces no additional
durable source state and never replaces required authoritative validation.

## Coordinator profile

The coordinator implements `pending_cache::UnassignedPending`, the
`unassigned-pending-work` profile. It ranks each entity by its oldest eligible,
unoccupied work slot. Ownership of one slot does not hide other slots on that
entity. Prepared, assigned and completed-but-unreconciled responsibilities are
excluded using the discovery job's execution snapshot. Admission remains
serialized; the usual source watches and owner installation checks protect
concurrent changes.

Each discovery updates the profile's logical time and ownership signals, then
re-evaluates retained records. Dormant records can become selectable after
settlement or time-dependent eligibility without another source write. Missing
records are repaired by population; population notifications wake sparse refill.
Selected candidate entities are still authoritatively re-read before preparation.

The [ready queue](ready-queue.md) opts into this profile with
`ReadyQueueOptions.discovery_cache = Some(CacheOptions::default())`. The default
is `None`, which retains legacy rotating key scans without installing a cache
wrapper or starting population. Disabling a previously enabled profile restores
the original store; an already-running read-only population pass may finish.
Direct engines can opt in before live tasks using
`Engine::configure_discovery_cache`; otherwise direct admission keeps key scans.
Authoritative idle checks bypass the profile. Reopen rebuilds the disposable view
from durable demand.

This changes discovery visibility, not the [scheduler's](scheduling.md) project/type
selection policy. No global age ranking, fairness bound or service-time bound is
promised. Independent population and many-project/skew validation remain
necessary; a single-project load comparison does not qualify fairness.

`CacheSnapshot` exposes retained records/bytes, hits/misses, truncation, eviction,
population passes/rows/time/errors. Ready-queue snapshots include these counters.
Storage telemetry separately measures pending scans, upper-bound queries and
uncached age scans, so population I/O is included when assessing savings.
