Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Revision | Mode | Ops | Backend | Workers | Samples | Drain s | Tasks/s | Owner % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-file+journal-file | 1 | 2 | 8.727 | 29.3 | 2.0 | 11.197 | 0.013 | 0.019 | 15.852 | 1.00 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-file+journal-file | 2 | 2 | 5.188 | 49.3 | 3.0 | 11.091 | 0.009 | 0.014 | 19.855 | 1.68 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-file+journal-file | 4 | 2 | 3.662 | 69.9 | 2.9 | 11.050 | 0.008 | 0.014 | 29.861 | 2.38 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-file+journal-file | 8 | 2 | 2.357 | 108.6 | 2.4 | 11.092 | 0.009 | 0.023 | 41.557 | 3.70 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-file+journal-file | 16 | 2 | 1.445 | 177.2 | 2.3 | 11.098 | 5.007 | 27.263 | 46.040 | 6.04 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-memory+journal-memory | 1 | 2 | 4.169 | 61.4 | 3.6 | 11.179 | 0.011 | 0.018 | 0.937 | 1.00 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-memory+journal-memory | 2 | 2 | 1.979 | 129.3 | 6.0 | 10.896 | 0.007 | 0.012 | 0.657 | 2.11 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-memory+journal-memory | 4 | 2 | 0.973 | 263.1 | 7.8 | 10.815 | 0.006 | 0.012 | 0.664 | 4.28 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-memory+journal-memory | 8 | 2 | 0.512 | 500.4 | 8.2 | 10.854 | 0.006 | 0.013 | 0.995 | 8.15 |
| 64 | 10 | concurrent-coordinator | concurrent | 8 | sqlite-memory+journal-memory | 16 | 2 | 0.263 | 974.8 | 11.4 | 10.954 | 0.107 | 0.819 | 1.162 | 15.87 |

Sequential owner occupancy includes awaited I/O; concurrent occupancy excludes it. Concurrent result application includes actor queueing, and batch durations overlap. Rows from different revisions or operation budgets are never pooled.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
