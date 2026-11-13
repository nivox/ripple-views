def fifo($pause):
  sort | reduce .[] as $release ({free:$pause,maximum:0};
    .free=([.free,$release]|max)+1 |
    .maximum=([.maximum,(.free-$release)]|max)) | .maximum;
[.[][] | . as $run |
  ([.completions[].offered_slot]|fifo($run.pause)) as $fifo |
  (all(.completions[]; .completion_slot-.offered_slot==.latency_slots and .latency_slots>0)) as $latency |
  (.completions|map([.group,.entity])|unique|length) as $unique |
  (all(.samples[]; . as $s |
    $s.outstanding == ([$run.completions[]|select(.offered_slot<$s.slot)]|length)-
      ([$run.completions[]|select(.completion_slot<=$s.slot)]|length))) as $accounting |
  if $latency and $accounting and $unique==.offered and (.completions|length)==.offered and
      .maximum_latency_slots==([.completions[].latency_slots]|max) and
      .debt_at_arrival_stop==.samples[.horizon-1].outstanding and .all_verified
  then {case,policy,burst,interval,per_arrival,offered,fifo_reference_max_latency_slots:$fifo,
        latency_verified:true,ordinal_identity_unique:true,backlog_verified:true}
  else error("invalid completion/backlog accounting") end]
