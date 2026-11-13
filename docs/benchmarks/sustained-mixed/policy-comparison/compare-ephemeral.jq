# jq -s -f compare-ephemeral.jq OLD_RR NEW_RR OLD_MAX NEW_MAX
def metrics:
  . as $s |
  {latency: .publication_latency.all,
   completed_inputs, assigned_tasks: .admitted_tasks, drain_seconds,
   record_reads: (.native_including_drain.store_get.calls +
                 (.native_including_drain.store_multi_get.items // 0)),
   read_calls: (.native_including_drain.store_get.calls +
               (.native_including_drain.store_multi_get.calls // 0)),
   pending_scan_calls: .native_including_drain.store_scan_pending.calls,
   pending_scan_rows: .native_including_drain.store_scan_pending.items,
   sqlite_commits: (.write_metrics_after.sqlite_write_commits -
                    .write_metrics_before.sqlite_write_commits),
   sqlite_writes: (.write_metrics_after.sqlite_applied_writes -
                   .write_metrics_before.sqlite_applied_writes),
   journal_syncs: (.write_metrics_after.journal_append_syncs -
                   .write_metrics_before.journal_append_syncs),
   owner_busy_seconds: .owner_including_drain.owner_busy_seconds,
   mean_acquisition_ms: .phases.task_acquisition.mean_ms,
   mean_selection_ms: .phases.task_selection.mean_ms,
   background_refill_seconds:
     (if .ready_queue_after_drain then
       .ready_queue_after_drain.refill_seconds - .ready_queue_before_arrivals.refill_seconds
      else null end),
   queue: (if .ready_queue_after_drain then
     reduce ["refill_calls", "prepared_tasks", "prepared_inputs", "claimed_tasks",
             "claimed_inputs", "invalidated_inputs", "invalidated_tasks",
             "discarded_preparation_inputs", "empty_pulls"][] as $key
       ({}; .[$key] = ($s.ready_queue_after_drain[$key] - $s.ready_queue_before_arrivals[$key]))
     else null end)};
. as $runs |
[range(0; 4; 2) as $i |
 ($runs[$i] | metrics) as $before |
 ($runs[$i + 1] | metrics) as $after |
 {policy: $runs[$i].policy, before: $before, after: $after,
  reduction_percent: {
    average_latency: (100 * (1 - $after.latency.avg_ms / $before.latency.avg_ms)),
    p95_latency: (100 * (1 - $after.latency.p95_ms / $before.latency.p95_ms)),
    record_reads: (100 * (1 - $after.record_reads / $before.record_reads))},
  sqlite_commit_increase_percent:
    (100 * ($after.sqlite_commits / $before.sqlite_commits - 1))}]
