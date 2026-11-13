def variant:
  if .checkpointed then "direct-checkpointed" elif .portable_reads then "queued-portable"
  elif .ready_queue then "queued-native" else "direct-native" end;
def ratio($n;$d): if $d==0 then null else $n/$d end;
map(. as $s | .after_drain.acked as $accepted | .native_including_drain as $n |
  .write_metrics_after.sqlite_timings as $a | .write_metrics_before.sqlite_timings as $b |
  {rate,duration_seconds,products,policy,controls:.experiment_controls,
   variant:(.experiment_controls|variant),trace_crc32:.workload_trace_crc32,
   accepted:$accepted,oracle_verified,dropped:.after_drain.dropped,
   publication_ms:.publication_latency.all,publication_by_type:.publication_latency.by_source_type,
   arrival_stop_debt:.at_arrival_stop.debt,trend,drain_seconds,
   completed_inputs,admitted_tasks,inputs_per_task:ratio(.completed_inputs;.admitted_tasks),
   free_task_slot_wait_seconds,
   native_read_calls:($n.store_get.calls+$n.store_multi_get.calls),
   native_read_items:($n.store_get.items+$n.store_multi_get.items),
   native_read_calls_per_change:ratio(($n.store_get.calls+$n.store_multi_get.calls);$accepted),
   native_read_items_per_change:ratio(($n.store_get.items+$n.store_multi_get.items);$accepted),
   native_read_calls_per_input:ratio(($n.store_get.calls+$n.store_multi_get.calls);.completed_inputs),
   pending_scan_calls:$n.store_scan_pending.calls,pending_scan_rows:$n.store_scan_pending.items,
   journal_calls:($n.journal_append.calls+$n.journal_append_batch.calls),
   journal_entries:($n.journal_append.items+$n.journal_append_batch.items),
   journal_entries_per_change:ratio(($n.journal_append.items+$n.journal_append_batch.items);$accepted),
   journal_syncs:(.write_metrics_after.journal_append_syncs-.write_metrics_before.journal_append_syncs),
   writes_per_change:ratio((.write_metrics_after.sqlite_applied_writes-.write_metrics_before.sqlite_applied_writes);$accepted),
   commits_per_change:ratio((.write_metrics_after.sqlite_write_commits-.write_metrics_before.sqlite_write_commits);$accepted),
   writes_per_commit:ratio((.write_metrics_after.sqlite_applied_writes-.write_metrics_before.sqlite_applied_writes);
     (.write_metrics_after.sqlite_write_commits-.write_metrics_before.sqlite_write_commits)),
   sqlite_spans:(["executor_wait","connection_wait","connection_operation","batch_commit"]|map(. as $key|
     {key:$key,value:{calls:($a[$key].calls-$b[$key].calls),seconds:(($a[$key].total_nanos-$b[$key].total_nanos)/1e9)}})|from_entries),
   actor_operations_per_change:ratio(.owner_including_drain.operations_completed;$accepted),
   result_calls_per_change:ratio(.phases.result_application.calls;$accepted),
   notes:"Native call snapshots may include in-flight discovery; spans overlap, commits are inside connection operations; task-slot wait includes no-demand idle time."})
