Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Backend | Workers | Samples | Drain s | Tasks/s | Coord % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 0 | sqlite-file+journal-file | 1 | 1 | 5.236 | 48.9 | 99.8 | 0.021 | 0.031 | 0.082 | 13.050 | 1.00 |
| 64 | 0 | sqlite-file+journal-file | 4 | 1 | 5.305 | 48.3 | 100.0 | 0.018 | 55.983 | 75.497 | 13.191 | 0.99 |
| 64 | 0 | sqlite-file+journal-file | 16 | 1 | 5.299 | 48.3 | 100.0 | 0.020 | 276.237 | 369.099 | 12.994 | 0.99 |
| 64 | 0 | sqlite-memory+journal-memory | 1 | 1 | 0.275 | 930.1 | 98.6 | 0.006 | 0.016 | 0.037 | 0.092 | 1.00 |
| 64 | 0 | sqlite-memory+journal-memory | 4 | 1 | 0.274 | 932.8 | 99.8 | 0.005 | 3.197 | 5.767 | 0.091 | 1.00 |
| 64 | 0 | sqlite-memory+journal-memory | 16 | 1 | 0.315 | 813.1 | 99.8 | 0.008 | 18.201 | 27.263 | 0.117 | 0.87 |

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
