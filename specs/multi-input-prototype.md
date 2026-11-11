# Multi-input prototype: consolidation record

Status: background record of an implemented proposal. The authoritative behavior
is documented in [multi-input tasks](../docs/multi-input-tasks.md), with the
implementation decisions recorded as **P30** and **P31** in the
[prototype decision log](../docs/prototype-decisions.md). Those documents
supersede this planning draft.

The prototype now journals a durable `TaskBatch` containing bounded compatible
frozen entity inputs. Each input retains its stable identity, original bounds,
metadata, lifetime, revision, and scope. Completion, target durability, coverage,
and reconciliation remain independent per input. Existing `TaskCreated` records
replay as singleton tasks. Backend write/result batches remain separate from
task ownership.

The worker-capacity choice is resolved: four task worker slots, sequential entity
callbacks within each task, and zero simulated processing delay. Admission uses
available worker capacity and currently ready compatible inputs, without waiting
for a full task. The scenario defaults of 32 inputs and 1 MiB per task remain
provisional limits, not permanent sizing decisions.

Further qualification remains necessary for deadline fairness under mixed
backlogs, real fan-out and retained-output memory, heterogeneous source/API
latencies, and deployment rollout when old readers cannot understand new task
events. Checkpoint promotion and remote worker claims remain separate future
protocols. The [validation record](../docs/validation.md) and linked benchmark
reports identify the tests and experiments actually performed; the implemented
protocol does not by itself establish production capacity or latency guarantees.

Future comparisons should continue to hold worker capacity and per-entity
execution semantics fixed while varying task count/byte limits, arrival
pressure, and coordinator operation capacity independently. Preserve observed
task-size distributions, ingestion and publication latency, pending backlog,
logical inputs, applied CAS writes/commits, and journal sync counts so configured
caps cannot be mistaken for actual batching or worker concurrency.
