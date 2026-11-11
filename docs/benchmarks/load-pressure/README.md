# Arrival pressure and the concurrent coordinator crossover

> Historical experiment: this report measures an earlier singleton-task revision.
> Its timings and conclusions apply to that revision and workload. See the
> [experiment index](../README.md), [current multi-input comparison](../multi-input-four-workers/README.md),
> and [sustained mixed-load report](../sustained-mixed/README.md) for later evidence.

The backlog hypothesis is supported for this finite commerce workload. Concurrent
execution becomes faster when enough independent results accumulate and the
operation budget permits useful overlap. Increasing arrival rate alone with a
small worker pool does not suffice. The earlier 16-worker sweep was not evidence
that concurrency is intrinsically slower.

No engine implementation was changed for these experiments. There are two
separate campaigns, all on local SQLite and file journal storage, with 128
products, 128 distinct changes, 512 tasks and 256 expected output documents.
Configured worker callback latency is 10 ms. Timing runs were isolated; builds
and correctness-tool checks ran outside them.

## Paced arrivals overlapping execution

The new [experimental driver](../../../examples/load_pressure.rs) runs producers
while tasks execute, rather than preloading demand. The sequential owner services
queued changes and ready result groups on its loop; independent concurrent
producers submit through the actor while workers submit individual results.
The sequential result group cap is 16. Concurrent worker submissions are single
results, so this campaign specifically exercises backend automatic combining.
The normal scenario driver comparison below checks the finding with its standard
opportunistic result pump and equal configured result-group caps.

These are offered rates for a finite 128-input sequence, not measured sustainable
arrival capacities. An absolute-clock producer catches up after delays. The
sequential producer has a bounded 128-input queue; the concurrent producer bounds
outstanding ingress futures at 64, with actor mailbox capacity 64. Timing starts
before backend open and finishes after all changes and tasks settle, before output
verification. Producer timings have different acknowledgement boundaries and
must not be compared as input-acceptance latency.

At **128 worker slots and 32 coordinator operations**, median end-to-end seconds:

| Offered changes/s | Sequential | Concurrent | Samples per design |
| --- | ---: | ---: | ---: |
| 25 | 5.275 | 5.289 | 2 |
| 100 | 1.497 | 1.712 | 2 |
| 200 | 1.461 | 1.566 | 5 |
| 400 | 1.458 | 1.383 | 5 |
| 800 | 1.445 | 1.316 | 5 |
| Unpaced burst | 1.433 | 1.244 | 5 |

The first tested crossover is between **200 and 400 offered changes/s**. At 400,
all concurrent observations (1.350–1.394 s) beat all sequential observations
(1.449–1.511 s). The burst observations also separate: concurrent 1.170–1.260 s,
sequential 1.416–1.533 s. This is approximately 15% more throughput in the burst.
Five samples and one graph do not establish a universal threshold.

At 16 worker slots, the burst remains slower concurrently: 2.917 versus 2.279 s
(two samples). With 128 workers but only eight coordinator operations it also
remains slower: 3.547 versus 1.433 s (two samples). Enough backlog and enough
operation capacity are both needed; a producer-rate setting alone is not the
controlling variable.

The stream campaign comprises 72 runs. Each run asserts 512 completed tasks,
256 output documents and idle completion, and checks every product's assembled
content and coverage. This experimental driver's legacy `peak_result_backlog`
field is mode-dependent: sequential means collected ready results, concurrent
means outstanding invocation jobs including callbacks. **Do not compare that
field across designs.** The production campaign below uses the normal driver's
comparable ready-result counters instead. The streaming driver does not perform
an explicit file reopen, so its evidence must not be described as a recovery test.

## Confirmation using the existing scenario drivers

The normal benchmark preloads changes, then drains the same workload. Both modes
use `RunOptions.result_batch=16`, admission batch 128 and admitted capacity 1024.
The concurrent operation limit is 32. All output values and coverage are verified,
and engine/file reopen checks run after each timing.

| Worker slots | Sequential drain s | Concurrent drain s | Sequential including ingestion s | Concurrent including ingestion s | Samples |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 1.381 | 2.713 | 1.926 | 2.818 | 2 |
| 32 | 0.783 | 1.579 | 1.388 | 1.682 | 2 |
| 64 | 0.775 | 0.997 | 1.401 | 1.106 | 5 |
| 128 | 0.803 | 0.733 | 1.391 | 0.840 | 5 |
| 256 | 0.819 | 0.650 | 1.425 | 0.760 | 2 |

There are distinct crossovers:

- **Ingestion plus drain:** first tested win at 64 workers, between 32 and 64.
- **Drain alone:** first tested win at 128 workers, between 64 and 128.

At 128 workers, drain ranges separate: concurrent 0.663–0.757 s and sequential
0.785–0.828 s. The five-run medians imply approximately **9.5% more drain
throughput**, and **40% less total completion time** including ingestion.
Ready-result backlog reached 128 in every concurrent run and 118–123 in the
sequential runs. Thus there really was accumulated ready work in both designs.
At 256 workers the result is stronger, but only two runs were performed.

Native counters at 128 workers show how this is possible: concurrent SQLite CAS
commits fell to a median 105 versus 187 sequentially, despite more applied entity
CAS writes (824 versus 785). Journal syncs were 108 versus 94. Fewer store commits
and overlap between independent store/journal durability phases can outweigh
additional journal syncs. That mechanism is consistent with the counters, but
native queue/service times were not separately profiled.

This campaign has 32 runs. Total across both campaigns: **104 verified runs**.
No sustained-arrival, remote-backend or power-loss qualification is implied.

## Logical work, entity writes and commits are different

A prototype task already contains **one frozen entity input**. We have not found
that tasks themselves are too coarse. Result application groups and backend
commit groups are separate layers of batching.

The logical transitions are fixed for these distinct inputs, but the number of
physical entity replacements need not be identical. A resolver may write target
demand and then reconcile its source. If a resolver and refresh finish for the
same source, one coordinator result batch can merge both source mutations into
one CAS. Independent CAS requests carry already-computed replacements; the
backend combiner preserves their conditions and splits repeated entity keys
instead of merging those replacements.

Consequently, this fixture can perform 896 uncoalesced entity writes (seven per
product), while coordinator coalescing reduces that number. A lower commit count
does not require fewer logical transitions, nor does every task result correspond
to exactly one physical entity CAS. The earlier results mixed these concepts.
The portable contract still requires only atomic per-record CAS, not multi-record
transaction semantics.

The useful next tuning question is how to preserve coordinator mutation
coalescing while allowing enough independent operations to fill backend batches.
These measurements support adapting active operation capacity to observed backlog;
they do not justify selecting 32 as a production default for every workload.

## Artifacts and reproduction

- [Streaming raw rows](results.jsonl), [analysis](analysis.json),
  [analysis program](analyze.jq), [execution script](run.sh).
- [Production-driver raw rows](production.jsonl),
  [analysis](production-analysis.json), [analysis program](analyze-production.jq),
  [execution script](production-run.sh).
- [Source checksums](sources.sha256).

The first pass used two repetitions. Arrival crossover points and 64/128-worker
production points were then extended to five. Sequential streaming runs ignore
the CLI operation argument; analysis normalizes that metadata to one so the
refinement's harmless argument difference does not split sequential samples.

From the repository root, in a fresh artifact destination (the scripts refuse
existing aggregate files):

```sh
nix develop --command cargo build --release --example load_pressure
nix develop --command cargo bench --bench backends --no-run
# Single paced-arrival experiment:
nix develop --command target/release/examples/load_pressure concurrent 128 128 400 32
# Full campaign scripts record their exact settings and workload sizes.
nix develop --command bash docs/benchmarks/load-pressure/run.sh
nix develop --command bash docs/benchmarks/load-pressure/production-run.sh
nix develop --command bash -c 'jq -s -f docs/benchmarks/load-pressure/analyze.jq docs/benchmarks/load-pressure/results.jsonl'
nix develop --command bash -c 'jq -s -f docs/benchmarks/load-pressure/analyze-production.jq docs/benchmarks/load-pressure/production.jsonl'
```

The scenario sources and published fixture outputs remain in RAM in both modes;
durable storage here means coordination state and execution history.
