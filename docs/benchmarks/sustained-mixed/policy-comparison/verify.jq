# jq -s --slurpfile summary <summary.json> -f verify.jq <publication-latencies.jsonl>
def statistics:
  sort_by(.nanos) | length as $n |
  {count:$n, min_ms:(.[0].nanos/1e6), max_ms:(.[-1].nanos/1e6),
   avg_ms:((map(.nanos)|add)/$n/1e6),
   p95_ms:(.[((($n*95+99)/100|floor)-1)].nanos/1e6)};
def agrees($a; $b):
  $a.count == $b.count and
  (["min_ms","max_ms","avg_ms","p95_ms"] |
    all(.[]; . as $key | ($a[$key]-$b[$key]|fabs) < 0.000001));
$summary[0] as $s |
statistics as $all |
(group_by(.source_type) |
 map({key:.[0].source_type, value:statistics}) | from_entries) as $by_source |
(sort_by(.ordinal) | map(.ordinal) == [range(0;$s.after_drain.enqueued)]) as $complete |
if $complete and $all.count == $s.after_drain.acked and
   $s.oracle_verified and $s.after_drain.debt.missing_versions == 0 and
   $s.after_drain.debt.stale_outputs == 0 and
   agrees($all; $s.publication_latency.all) and
   (["Price","Variant","Product"] |
     all(.[]; . as $kind | agrees($by_source[$kind]; $s.publication_latency.by_source_type[$kind])))
then {policy:$s.policy, all:$all, by_source_type:$by_source,
      ordinal_range_complete:$complete, summary_matches:true, oracle_verified:true}
else error("raw latency observations do not match summary or final oracle") end
