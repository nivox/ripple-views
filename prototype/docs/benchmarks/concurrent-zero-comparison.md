Medians within each revision; latency p95 values are per-run histogram upper bounds.

| Backend | Products | Delay ms | Workers | Control s | Candidate s | Speedup | Result wait p95: control / candidate ms | Candidate owner % | Mean batch | Append syncs: control / candidate | CAS commits: candidate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite-file+journal-file | 64 | 0 | 1 | 4.739 | 4.962 | 0.96 | 0.082 / 0.010 | 3.2 | 1.00 | 642 / 642 | 408 |
| sqlite-file+journal-file | 64 | 0 | 4 | 2.129 | 3.124 | 0.68 | 25.166 / 0.011 | 3.2 | 1.00 | 289 / 544 | 391 |
| sqlite-file+journal-file | 64 | 0 | 16 | 0.580 | 1.635 | 0.35 | 27.263 / 10.486 | 2.1 | 1.33 | 77 / 266 | 236 |
| sqlite-memory+journal-memory | 64 | 0 | 1 | 0.249 | 0.403 | 0.62 | 0.037 / 0.005 | 14.1 | 1.00 | 0 / 0 | 412 |
| sqlite-memory+journal-memory | 64 | 0 | 4 | 0.062 | 0.168 | 0.37 | 1.311 / 0.005 | 23.5 | 1.00 | 0 / 0 | 408 |
| sqlite-memory+journal-memory | 64 | 0 | 16 | 0.029 | 0.056 | 0.51 | 1.704 / 0.360 | 25.7 | 1.16 | 0 / 0 | 232 |

Append syncs use measured counts when present; legacy unbatched controls use their one-sync-per-record count. CAS commits exclude configuration, migration, deletion, and uncertain outcomes. Sequential owner occupancy includes I/O; concurrent owner occupancy counts only synchronous transitions, so those percentages have different meanings. Result wait ends at submission; concurrent actor queueing is included in result application.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
