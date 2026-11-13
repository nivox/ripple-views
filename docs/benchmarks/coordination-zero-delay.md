Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Backend | Workers | Samples | Drain s | Tasks/s | Coord % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 0 | sqlite-file+journal-file | 1 | 1 | 5.241 | 48.8 | 99.8 | 0.017 | 0.030 | 0.074 | 13.178 | 1.00 |
| 64 | 0 | sqlite-file+journal-file | 4 | 1 | 5.237 | 48.9 | 100.0 | 0.016 | 55.188 | 75.497 | 13.177 | 1.00 |
| 64 | 0 | sqlite-file+journal-file | 16 | 1 | 5.237 | 48.9 | 100.0 | 0.021 | 269.879 | 335.544 | 12.982 | 1.00 |
| 64 | 0 | sqlite-memory+journal-memory | 1 | 1 | 0.304 | 842.9 | 99.2 | 0.006 | 0.017 | 0.041 | 0.100 | 1.00 |
| 64 | 0 | sqlite-memory+journal-memory | 4 | 1 | 0.293 | 874.9 | 99.8 | 0.005 | 3.401 | 6.291 | 0.094 | 1.04 |
| 64 | 0 | sqlite-memory+journal-memory | 16 | 1 | 0.306 | 837.2 | 99.8 | 0.007 | 17.669 | 27.263 | 0.105 | 0.99 |

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
