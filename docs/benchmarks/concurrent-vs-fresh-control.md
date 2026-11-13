Medians within each revision; latency p95 values are per-run histogram upper bounds.

| Backend | Products | Delay ms | Workers | Control s | Candidate s | Speedup | Result wait p95: control / candidate ms | Candidate owner % | Mean batch | Append syncs: control / candidate | CAS commits: candidate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite-file+journal-file | 64 | 10 | 1 | 8.318 | 8.727 | 0.95 | 0.123 / 0.019 | 2.0 | 1.00 | 642 / 642 | 410 |
| sqlite-file+journal-file | 64 | 10 | 2 | 4.396 | 5.188 | 0.85 | 5.308 / 0.014 | 3.0 | 1.00 | 405 / 610 | 410 |
| sqlite-file+journal-file | 64 | 10 | 4 | 2.340 | 3.662 | 0.64 | 13.107 / 0.014 | 2.9 | 1.01 | 280 / 527 | 386 |
| sqlite-file+journal-file | 64 | 10 | 8 | 1.222 | 2.357 | 0.52 | 13.107 / 0.023 | 2.4 | 1.07 | 144 / 341 | 285 |
| sqlite-file+journal-file | 64 | 10 | 16 | 0.693 | 1.445 | 0.48 | 17.302 / 27.263 | 2.3 | 1.64 | 90 / 219 | 189 |
| sqlite-memory+journal-memory | 64 | 10 | 1 | 3.870 | 4.169 | 0.93 | 0.119 / 0.018 | 3.6 | 1.00 | 0 / 0 | 410 |
| sqlite-memory+journal-memory | 64 | 10 | 2 | 1.820 | 1.979 | 0.92 | 0.123 / 0.012 | 6.0 | 1.00 | 0 / 0 | 410 |
| sqlite-memory+journal-memory | 64 | 10 | 4 | 0.903 | 0.973 | 0.93 | 2.621 / 0.012 | 7.8 | 1.01 | 0 / 0 | 376 |
| sqlite-memory+journal-memory | 64 | 10 | 8 | 0.444 | 0.512 | 0.87 | 2.032 / 0.013 | 8.2 | 1.06 | 0 / 0 | 274 |
| sqlite-memory+journal-memory | 64 | 10 | 16 | 0.227 | 0.263 | 0.86 | 3.277 / 0.819 | 11.4 | 1.28 | 0 / 0 | 234 |

Append syncs use measured counts when present; legacy unbatched controls use their one-sync-per-record count. CAS commits exclude configuration, migration, deletion, and uncertain outcomes. Sequential owner occupancy includes I/O; concurrent owner occupancy counts only synchronous transitions, so those percentages have different meanings. Result wait ends at submission; concurrent actor queueing is included in result application.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
