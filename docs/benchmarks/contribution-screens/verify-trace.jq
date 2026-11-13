# jq -s --slurpfile trace workload-trace.jsonl --slurpfile summary summary.json -f verify-trace.jq publication-latencies.jsonl
def kinds: ["Price","Variant","Product"];
$summary[0] as $s |
([range(0;$s.after_drain.offered)|[kinds[.%3], .%$s.products]]|sort) as $expected |
($trace|map([.source_type,.entity_index])|sort) as $actual |
if $expected==$actual and ($trace|map(.ordinal))==[range(0;$s.after_drain.offered)] and
   all(.[];. as $row | $trace[$row.ordinal].source_type==$row.source_type)
then {trace_multiset_verified:true,source_labels_verified:true,offers:($trace|length)}
else error("trace multiset or per-ordinal source labels differ") end
