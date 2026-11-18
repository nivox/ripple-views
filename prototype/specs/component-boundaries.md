# Component extraction proposal: implemented

Status: the five-component extraction and scheduler-internal admission policy
have been implemented. Accepted ownership, exact interfaces, ordering and the
current diagram are consolidated in [the component map](../docs/component-map.md)
and [scheduler implementation boundary](../docs/scheduling.md#implementation-boundary).
Those documents are authoritative; this file records the original design intent.

The extraction separates source coordination storage, task execution storage,
ingestion, scheduling and task control inside the existing single-partition
runtime. `Engine` remains a public compatibility facade. It does not introduce
independent services, task tables, cross-store transactions, remote worker leases,
or a new checkpoint format.

The implementation work comprised shared entity demand/settlement mutations,
encapsulated task state and replay, admission planning separated from installation,
unified ingress/propagation mutation execution, task-controller lifecycle and
worker protocol, and explicit concurrent operation snapshots/state transfers.
Policy selection remains inside the scheduler and advances only with installed
admission responsibility.

Any further changes to those boundaries should update `docs/`, rather than
extending this historical proposal as an alternative specification.
