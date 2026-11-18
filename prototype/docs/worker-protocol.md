# Worker assignments and result acknowledgements

Workers make execution decisions from explicit assignments and acknowledgements.
They do not read live task IDs, coordinator snapshots, private execution records
or coordinator-owned cursor state. The current API implements this boundary for
local clients; it does not implement a network transport, durable remote claims,
leases, automatic reassignment or cross-process incarnation fencing.

## Dispatch

`CoordinatorHandle::worker()` returns a restricted `WorkerHandle`. Its methods
request work, take ready assignments, submit results, retry a submission and
acknowledge a completed submission. It exposes no snapshot, ingestion,
reconciliation or execution-registry methods. `Engine::request_work` provides
the corresponding sequential coordinator operation.

`WorkRequest::Tasks` requests singleton assignments with a bounded live-input
budget. `WorkRequest::Batches` requests compatible batches with existing input
and byte limits. `WorkOffer.assignments` contains only the offered work. Each
`Assignment` has a batch ID and `AssignedInput` members carrying their frozen
`Task` plus the resolver continuation to use for the next callback. Additional
admission counts in the offer are diagnostics; workers do not use a global
registry to reconstruct assignments. An empty offer does not establish global
quiescence or future eligibility.

Dispatch first offers recovered/unassigned unfinished work, then admits fresh
work within capacity. Delivered inputs are tracked as assigned inside the
coordinator and are not offered to another worker. A nonfinal page remains with
its original worker; its next cursor arrives in the acknowledgement. Checkpointed
recovery includes the acknowledged continuation in the new assignment.
Ephemeral recovery creates fresh inputs and starts their traversal again.

With a configured ready queue, `WorkerHandle::take_ready()` performs the same
atomic FIFO/source-freshness assignment as the existing pull API, returning
fresh assignments with no initial continuation. Direct work requests are rejected
while that queue is enabled. Existing queue limits and invalidation rules apply.

Use one dispatch model for an owner. The lower-level `schedule`, `schedule_batches`
and raw result APIs remain available for coordinator controls and compatibility;
mixing independent dispatchers is not an ownership protocol.

## Submission and acknowledgement

The client chooses a unique submission ID before sending its results. IDs are
1–128 bytes; clients use a new UUID for each result group/page. Each request has
1–256 distinct results for assigned inputs. Result payloads and all assignment,
request and response types support serialization. A submission follows this
exchange:

1. `submit_results(id, results)` transfers the original answers into a bounded
   coordinator-owned receipt and performs an application attempt.
2. `SubmissionStatus` returns the same submission ID and an acknowledgement for
   every original input, in request order.
3. `Pending` keeps the original answer with the coordinator. The worker calls
   `retry_submission(id)` rather than reading engine state, recomputing the
   callback or reconstructing an answer from a missing task ID.
4. `Continue { continuation }` permits the next resolver callback using exactly
   that token. The previous page's target effects and, in checkpointed mode,
   progress record precede this acknowledgement.
5. `Complete` confirms final durable source reconciliation. Only this response
   permits the worker to retire that input and, when all members finish, release
   its task slot.
6. After receiving non-pending responses for every input in a submission, call
   `acknowledge_submission(id)` to release its receipt. A mixed submission can
   authorize one input's next page while a sibling remains pending. Drivers keep
   local per-input acknowledgement state to avoid processing repeated replies
   twice.

A later coordinator reconciliation pass may settle a pending result. Retrying
its accepted submission then returns an explicit `Complete`, even though the
execution slot has already disappeared internally. The receipt proves that the
coordinator accepted that exact answer earlier; an arbitrary missing input ID
or unknown receipt is always an error. Workers never infer success from absence.

Retries make one bounded application attempt per request, using the existing
per-record CAS attempt limits. Pending results do not hold an operation slot
between requests. Other submissions, ingress and controls can progress; the
scenario drivers retain their bounded step budgets and fair result queues.

## Lost replies, errors and lifetime

A client that loses a submission response can resend `submit_results` with the
same ID and identical answers, or retry the known ID. The coordinator retains
completed and nonfinal acknowledgements until explicit receipt release, so a
repeated response does not reapply its already acknowledged effects. Reusing an
ID with different answers is rejected. While an application attempt is in
flight, another operation on that receipt returns `Error::WorkerBusy`; retry the
same identity later. Different receipts cannot concurrently own a pending answer
for the same input.

Registration errors such as invalid ownership, count or receipt capacity reject
before application. `Error::WorkerSubmissionFailed` means an accepted attempt
failed as a whole: stop the worker session and reopen the owner. The coordinator
does not manufacture partial success from an error. Existing journal uncertainty
still fences the owner. Unknown input IDs and unknown/released receipts remain
errors. Releasing a pending or failed receipt is rejected.

The actor continues an accepted submission after requester cancellation and
retains its receipt for a later response. An assignment cancelled before reply
delivery remains available for another dispatch. Successful reply delivery
transfers assignment responsibility; cancellation after delivery does not
implicitly relinquish it. These are local delivery semantics, not a network
claim/lease guarantee.

Receipts are volatile in both execution modes. They are not an accepted-but-
unapplied durable result log. Shutdown finishes accepted operations and discards
remaining volatile receipts with the owner; recovery uses durable entity demand
and the selected execution mode's task checkpoints. Clients obtain new
assignments from the reopened owner rather than treating an unknown old receipt
as successful. In the exclusive sequential runner, a supervisor may call
`abandon_worker_session()` only after stopping/joining all local callbacks;
durable effects and checkpoints remain and may be repeated. It is not a remote
worker cancellation or fencing API.

## Bounds

The existing 1024-live-input cap remains. Separately, retained receipts may hold
at most 1024 result members and 64 MiB of encoded original answers per owner;
completed answers awaiting client acknowledgement count against these bounds.
Each receipt has at least one member, bounding receipt count as well. Registration
rejects over-budget requests before inserting or applying them. Releasing
completed receipts restores capacity. These are encoded-payload/count budgets,
not exact RSS limits; existing result/page and backend limits still apply.
There is no unbounded completed-submission history or silent receipt eviction.

## Drivers and observation

The sustained harness, current four-worker batch runner and legacy singleton
runners now dispatch from work offers and advance from receipt responses. The
batch callback loop receives an `Assignment` and a `WorkerResults` connection,
which supplies only result submission/retry/release methods. It cannot inspect
coordinator state. Sequential execution uses a coordinator-side adapter for the
same messages. Resolver cursors are retained locally from assignments and
`Continue` acknowledgements.

Supervisor-only quiescence/reconciliation operations and separate diagnostic
snapshots remain available for bootstrap, drain, recovery or measurement.
Periodic diagnostic samples do not choose worker callbacks, cursor movement,
result retries or input completion. Sustained output labels their cost
`observer_snapshot` and marks the worker protocol version explicitly. Historical
benchmark reports measured earlier drivers and must not be treated as fresh
performance evidence for this protocol.

The [protocol tests](../tests/worker_protocol.rs) round-trip messages through
serialization and gate storage to verify completion barriers, cancellation,
receipt retries after external settlement, checkpoint/ephemeral resume,
assignment delivery and bounded receipt retention. Existing batching, fairness,
worker cancellation and process-recovery tests cover the underlying protocols.
