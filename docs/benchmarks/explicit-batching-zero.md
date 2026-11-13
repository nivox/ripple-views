Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Backend | Workers | Samples | Drain s | Tasks/s | Coord % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 0 | sqlite-file+journal-file | 1 | 1 | 4.739 | 54.0 | 99.8 | 0.020 | 0.039 | 0.082 | 13.186 | 1.00 |
| 64 | 0 | sqlite-file+journal-file | 4 | 1 | 2.129 | 120.3 | 99.9 | 0.021 | 10.922 | 25.166 | 16.002 | 2.23 |
| 64 | 0 | sqlite-file+journal-file | 16 | 1 | 0.580 | 441.2 | 99.8 | 0.044 | 12.148 | 27.263 | 16.293 | 8.17 |
| 64 | 0 | sqlite-memory+journal-memory | 1 | 1 | 0.249 | 1028.4 | 99.1 | 0.006 | 0.017 | 0.037 | 0.085 | 1.00 |
| 64 | 0 | sqlite-memory+journal-memory | 4 | 1 | 0.062 | 4099.7 | 99.3 | 0.008 | 0.238 | 1.311 | 0.190 | 3.99 |
| 64 | 0 | sqlite-memory+journal-memory | 16 | 1 | 0.029 | 8840.5 | 98.8 | 0.029 | 0.327 | 1.704 | 0.689 | 8.60 |

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
