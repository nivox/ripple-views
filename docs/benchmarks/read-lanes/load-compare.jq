def pct($new;$old):100*($new/$old-1);
map(select(.sqlite_connection_mode=="separated" and .point_read_batching))|.[0] as $new |
$control[0] as $old |
def cpu($text):
  ($text|capture("User time \\(seconds\\): (?<n>[0-9.]+)").n|tonumber) as $u |
  ($text|capture("System time \\(seconds\\): (?<n>[0-9.]+)").n|tonumber) as $s |
  {user_seconds:$u,system_seconds:$s,total_seconds:($u+$s),
   peak_rss_kib:($text|capture("Maximum resident set size \\(kbytes\\): (?<n>[0-9]+)").n|tonumber)};
(cpu($new_time)) as $nc | (cpu($old_time)) as $oc |
{scope:"One matched five-minute pair, current first; not a repeated capacity qualification",
 current:{latency:$new.publication_latency.all,cpu:$nc,
   scans:$new.native_including_drain.store_scan_pending.calls,
   scan_rows:$new.native_including_drain.store_scan_pending.items,
   refills:($new.ready_queue_after_drain.refill_calls-$new.ready_queue_before_arrivals.refill_calls),
   tasks:$new.admitted_tasks,inputs:$new.completed_inputs,
   commits:($new.write_metrics_after.sqlite_write_commits-$new.write_metrics_before.sqlite_write_commits),
   writes:($new.write_metrics_after.sqlite_applied_writes-$new.write_metrics_before.sqlite_applied_writes)},
 control:{latency:$old.publication_latency.all,cpu:$oc,
   scans:$old.native_including_drain.store_scan_pending.calls,
   scan_rows:$old.native_including_drain.store_scan_pending.items,
   refills:($old.ready_queue_after_drain.refill_calls-$old.ready_queue_before_arrivals.refill_calls),
   tasks:$old.admitted_tasks,inputs:$old.completed_inputs,
   commits:($old.write_metrics_after.sqlite_write_commits-$old.write_metrics_before.sqlite_write_commits),
   writes:($old.write_metrics_after.sqlite_applied_writes-$old.write_metrics_before.sqlite_applied_writes)},
 changes_percent:{average_latency:pct($new.publication_latency.all.avg_ms;$old.publication_latency.all.avg_ms),
   p95_latency:pct($new.publication_latency.all.p95_ms;$old.publication_latency.all.p95_ms),
   process_cpu:pct($nc.total_seconds;$oc.total_seconds),peak_rss:pct($nc.peak_rss_kib;$oc.peak_rss_kib),
   commits:pct(($new.write_metrics_after.sqlite_write_commits-$new.write_metrics_before.sqlite_write_commits);
     ($old.write_metrics_after.sqlite_write_commits-$old.write_metrics_before.sqlite_write_commits)),
   scans:pct($new.native_including_drain.store_scan_pending.calls;$old.native_including_drain.store_scan_pending.calls)}}
