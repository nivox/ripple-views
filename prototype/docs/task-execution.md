# Task execution modes

Entity demand, routing evidence, record lifetimes/revisions and proven coverage
are authoritative durable coordination state. Task execution has two modes:

| Property | Ephemeral (default) | Checkpointed |
| --- | --- | --- |
| Creation, membership, identities | Memory | Journaled frozen snapshot |
| Resolver continuation | Memory | `InputProgress` after all preceding targets commit |
| Final outcome awaiting reconciliation | Memory | `InputCompleted` |
| Slot release | After durable entity reconciliation | After reconciliation and `Reconciled` |
| Process recovery | Discover pending demand; create fresh identities/current snapshots | Recover frozen inputs, continuation and outstanding outcomes |
| Task journal operations | None, including reads and initialization | Required |

Both modes can repeat computation after interruption. The former name
“restartable” is retired: it described the old journaled-creation protocol with
volatile cursors, rather than a useful distinction between these two modes.
Historical benchmark artifacts retain that older meaning and do not measure the
new ephemeral protocol or acknowledged continuation checkpoints.

## API and ownership

`Engine::open_ephemeral(store, configuration)` and its `_with_policy` variant
require no journal. `ConcurrentCoordinator::open_ephemeral` adds actor options.
`Engine::open_checkpointed(store, journal, configuration)` and the corresponding
concurrent constructor explicitly replay journal history. Both expose policy
variants. `ExecutionMode::{Ephemeral, Checkpointed}` selects scenario-runner mode
through `open_with_execution_mode`; scenario `open` defaults to ephemeral and
`open_checkpointed` provides the journaled control.

The older `Engine::open`, `Engine::open_with_policy` and corresponding actor APIs
remain source-compatible ephemeral constructors: their journal parameter is
unused. They neither replay nor modify supplied history. Prefer the explicit
constructors in new code. `Engine::execution_mode()` reports the mode.

Configuration is still validated and persisted in the coordination store in
both modes. Direct users must enforce one owner per logical partition. The file
scenario backend still opens/locks its journal file to retain its existing
process-exclusion and diagnostics lifecycle; ephemeral execution does not write
task records or use that handle. “No task journal” does not mean demand is
ephemeral or that the memory backend survives process loss.

## Ephemeral ordering and recovery

Workers use the [assignment/result protocol](worker-protocol.md). Assignments
include initial/resume cursors, and submission responses explicitly report
pending, completed or next-page status. A restricted worker connection exposes
no coordinator snapshot. The raw result APIs below remain coordinator-side
primitives; worker retries use bounded coordinator-owned submission receipts.

1. Commit entity demand before acknowledging ingestion.
2. Select eligible compatible inputs and reserve their work slots in memory.
3. A resolver durably merges every target in a page before advancing its cursor.
4. A materializer publishes or verifies ordered output before returning coverage.
5. Retain the final outcome in memory while reconciling the source by guarded
   CAS. Accept final completion only after this durable reconciliation settles.
6. Release the input slot. There is no task creation, progress, completion or
   settlement journal event, entry ID allocation, or journal serialization.

Partial resolver effects are safe to repeat. A crash before source settlement
leaves pending source demand, so discovery starts a new traversal. Publication
followed by a crash before coverage settlement repeats publication or verifies
the existing output; destination ordering remains required. A crash after the
source CAS requires no task recovery. Newer revisions/scopes survive old resolver
outcomes; coverage merges monotonically against current refresh bounds. Missing
records are not recreated during reconciliation.

The [ready queue](ready-queue.md#source-change-invalidation) may discard superseded
ephemeral inputs before assignment. This changes only volatile preparation and
slot accounting; durable pending demand remains untouched. Clean sibling inputs
retain their identities and order. Once assigned, an input is not cancelled by
this mechanism and settles using the normal revision/coverage safeguards.

If reconciliation fails, the raw API returns `Deferred`. The worker protocol
retains the original answer in the coordinator and returns `Pending`; the client
retries its submission ID and receives an explicit final acknowledgement,
including when another reconciliation pass settled the result. The actor continues
accepted operations after caller cancellation. Process loss may discard that
answer and repeat computation. Unknown/stale task IDs are rejected and never
reconstruct work from a response. Remote worker claims, leases, incarnation
fencing and cross-process response transport are not implemented.

## Checkpointed ordering and recovery

Creation remains durable before dispatch. After a nonfinal resolver page's
targets commit, append `InputProgress { task_id, continuation }` before installing
or acknowledging that continuation. Tokens must be nonempty, at most 64 KiB,
different from the prior token, and belong to an unfinished resolver input.
Replay rejects progress for unknown/completed inputs or refresh work. Final
outcomes and reconciliation retain their existing separate durability barriers.
An ambiguous journal transition fences all dependent operations until reopen.

This is an applied-page checkpoint. It does not implement durable worker claims,
an accepted-but-unapplied page log, retry diagnostics, live promotion, or remote
execution. A crash before the progress checkpoint may repeat the page; an
acknowledged checkpoint resumes its next page. Creation/progress/completion
history remains append-only without snapshots or GC.

Legacy `TaskCreated` and `TaskBatchCreated` records remain readable. A legacy
unfinished input with no `InputProgress` resumes with no continuation. New
progress records require a binary that understands them; old binaries cannot
reopen a journal containing those records.

## Changing modes

Stop/drain the old owner before opening another mode. Ephemeral open deliberately
uses current durable demand and fresh identities, not old frozen tasks. It leaves
any existing journal untouched. Reopening that historical journal later as
checkpointed can replay old unfinished responsibilities; it is not an automatic
migration or an archive to reuse after intervening ephemeral execution. Settle
the old checkpointed workload first or retain its journal as historical evidence
and start a separately initialized checkpointed history with a qualified pairing
procedure. Do not delete or silently reset an active journal to switch modes.
