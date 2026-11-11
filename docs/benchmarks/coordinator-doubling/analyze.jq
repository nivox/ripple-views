def med:
  sort | if length % 2 == 0 then (.[length/2-1] + .[length/2])/2 else .[length/2] end;
def seconds: .execution.elapsed_seconds;
def latency: .execution.result_wait.mean_ms + .execution.result_apply.mean_ms;
. as $all |
[group_by([.backend,.coordinator_mode,.coordination_parallelism])[] |
  . as $samples |
  .[0] as $first |
  [$all[] | select(.backend == $first.backend and .coordinator_mode == "concurrent" and .coordination_parallelism == 1)] as $one |
  [$all[] | select(.backend == $first.backend and .coordinator_mode == "sequential")] as $sequential |
  {
    backend: $first.backend, mode: $first.coordinator_mode,
    operations: $first.coordination_parallelism, samples: length,
    drain_seconds: (map(seconds)|med),
    drain_range_seconds: [(map(seconds)|min),(map(seconds)|max)],
    tasks_per_second: (map(.execution.completed_tasks_per_second)|med),
    throughput_relative_to_one: (($one|map(seconds)|med)/(map(seconds)|med)),
    time_relative_to_sequential: ((map(seconds)|med)/($sequential|map(seconds)|med)),
    result_delay_ms: (map(latency)|med),
    mean_result_batch: (map(.execution.average_result_batch_size)|med),
    journal_append_syncs: (map(.write_metrics.journal_append_syncs)|med),
    sqlite_cas_commits: (map(.write_metrics.sqlite_write_commits)|med),
    owner_busy_percent: (map(.execution.coordinator_occupancy*100)|med),
    actual_peak_operations: [(map(.execution.peak_coordination_operations)|min),(map(.execution.peak_coordination_operations)|max)],
    slower_than_one_in_paired_trials: ([.[] as $sample | $one[] | select(.repetition == $sample.repetition) | select($sample.execution.elapsed_seconds > .execution.elapsed_seconds)]|length),
    slower_than_previous_doubling_in_paired_trials:
      (if $first.coordinator_mode == "concurrent" and $first.coordination_parallelism > 1 then
        [$samples[] as $sample | $all[] | select(.backend==$first.backend and .coordinator_mode=="concurrent" and .coordination_parallelism==($first.coordination_parallelism/2) and .repetition==$sample.repetition) | select($sample.execution.elapsed_seconds>.execution.elapsed_seconds)]|length
      else null end)
  }]
