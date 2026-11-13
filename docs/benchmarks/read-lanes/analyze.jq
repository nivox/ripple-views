map(. as $s | .write_metrics_after.sqlite_timings as $a | .write_metrics_before.sqlite_timings as $b |
 {mode:.sqlite_connection_mode,read_batching:.point_read_batching,
  offered:.after_drain.offered,acknowledged:.after_drain.acked,dropped:.after_drain.dropped,oracle_verified,
  publication_latency:.publication_latency.all,trend,drain_seconds,
  native_read_calls:(.native_including_drain.store_get.calls+.native_including_drain.store_multi_get.calls),
  native_read_items:(.native_including_drain.store_get.items+.native_including_drain.store_multi_get.items),
  commits_with_applied_writes:(.write_metrics_after.sqlite_write_commits-.write_metrics_before.sqlite_write_commits),
  writes:(.write_metrics_after.sqlite_applied_writes-.write_metrics_before.sqlite_applied_writes),
  lanes:(["write","point-read","scan"]|map(. as $key| {key:$key,value:{
    calls:($a.by_lane[$key].connection_operation.calls-$b.by_lane[$key].connection_operation.calls),
    executor_wait_seconds:(($a.by_lane[$key].executor_wait.total_nanos-$b.by_lane[$key].executor_wait.total_nanos)/1e9),
    lock_wait_seconds:(($a.by_lane[$key].connection_wait.total_nanos-$b.by_lane[$key].connection_wait.total_nanos)/1e9),
    operation_seconds:(($a.by_lane[$key].connection_operation.total_nanos-$b.by_lane[$key].connection_operation.total_nanos)/1e9)
  }})|from_entries)})
