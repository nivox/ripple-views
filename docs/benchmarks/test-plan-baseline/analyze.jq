def median: sort | length as $n | if $n%2==1 then .[($n/2|floor)] else (.[($n/2-1)]+.[($n/2)])/2 end;
def spread: {median:median,min:min,max:max,values:.};
def paired_interval:
  length as $n | (add/$n) as $mean |
  if $n==5 then
    (map((.-$mean)*(.-$mean))|add/($n-1)/$n|sqrt) as $se |
    {mean:$mean,lower:($mean-2.776445105*$se),upper:($mean+2.776445105*$se),
     method:"95% Student t interval of paired percentage effects, df=4; assumes independent blocks and approximately normal effects"}
  else {mean:$mean,method:"Insufficient blocks for the five-block interval"} end;
# Inputs are ordered block then policy by the runner's glob; pair within blocks.
. as $runs |
(group_by(.policy) | map({key:.[0].policy,value:{runs:length,
  average_ms:(map(.publication_latency.all.avg_ms)|spread),
  p95_ms:(map(.publication_latency.all.p95_ms)|spread),
  drain_seconds:(map(.drain_seconds)|spread)}})|from_entries) as $policies |
[range(0;length;2) as $i | $runs[$i:$i+2] | sort_by(.policy) |
  {max_latency_p95_ms:.[0].publication_latency.all.p95_ms,round_robin_p95_ms:.[1].publication_latency.all.p95_ms,
   p95_effect_percent:(100*(.[0].publication_latency.all.p95_ms/.[1].publication_latency.all.p95_ms-1)),
   average_effect_percent:(100*(.[0].publication_latency.all.avg_ms/.[1].publication_latency.all.avg_ms-1))}] as $pairs |
{policies:$policies,paired_effects:$pairs,
 paired_p95_effect_percent:($pairs|map(.p95_effect_percent)|spread),
 paired_p95_interval:($pairs|map(.p95_effect_percent)|paired_interval),
 uncertainty:"Run-level effects; the interval is assumption-dependent and exploratory with five blocks.",
 correctness:all($runs[];.oracle_verified and .after_drain.dropped==0 and .after_drain.offered==.after_drain.acked)}
