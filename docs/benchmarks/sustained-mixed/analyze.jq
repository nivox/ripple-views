def seconds: .total_nanos/1000000000;
{rate,duration_seconds,products,worker_slots,coordinator_operations,
 offered:.at_arrival_stop.offered,acknowledged:.at_arrival_stop.acked,dropped:.at_arrival_stop.dropped,backlog:.at_arrival_stop.backlog,
 actual_offered_per_second:(.at_arrival_stop.offered/.at_arrival_stop.seconds),acknowledged_per_second:(.at_arrival_stop.acked/.at_arrival_stop.seconds),
 dirty_outputs:.at_arrival_stop.debt.stale_outputs,missing_versions:.at_arrival_stop.debt.missing_versions,oldest_dirty_seconds:.at_arrival_stop.debt.oldest_dirty_seconds,
 trend,drain_seconds,oracle_verified,phases:.phases_during_arrivals,
 native_operations:(.native_during_arrivals|with_entries(.value|={calls,items,failures,total_seconds:seconds,mean_ms:(if .calls>0 then .total_nanos/.calls/1000000 else 0 end),p95_upper_ms:(if .p95_upper_nanos!=null then .p95_upper_nanos/1000000 else null end)})),
 actor:.owner_during_arrivals}
