Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Backend | Workers | Samples | Drain s | Tasks/s | Coord % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 10 | sqlite-file+journal-file | 1 | 2 | 8.794 | 29.1 | 67.3 | 11.155 | 0.076 | 0.115 | 15.176 | 1.00 |
| 64 | 10 | sqlite-file+journal-file | 2 | 2 | 5.257 | 48.7 | 99.7 | 11.112 | 7.492 | 13.107 | 13.140 | 1.67 |
| 64 | 10 | sqlite-file+journal-file | 4 | 2 | 5.282 | 48.5 | 99.7 | 11.115 | 44.544 | 62.915 | 13.100 | 1.66 |
| 64 | 10 | sqlite-file+journal-file | 8 | 2 | 5.248 | 48.8 | 99.7 | 11.099 | 116.441 | 150.995 | 13.010 | 1.68 |
| 64 | 10 | sqlite-file+journal-file | 16 | 2 | 5.268 | 48.6 | 99.8 | 11.088 | 262.920 | 335.544 | 13.025 | 1.67 |
| 64 | 10 | sqlite-memory+journal-memory | 1 | 2 | 3.893 | 65.8 | 26.1 | 11.172 | 0.077 | 0.106 | 0.709 | 1.00 |
| 64 | 10 | sqlite-memory+journal-memory | 2 | 2 | 1.934 | 132.4 | 37.8 | 11.116 | 1.082 | 5.505 | 0.348 | 2.01 |
| 64 | 10 | sqlite-memory+journal-memory | 4 | 2 | 0.904 | 283.1 | 56.7 | 11.030 | 0.920 | 3.801 | 0.201 | 4.31 |
| 64 | 10 | sqlite-memory+journal-memory | 8 | 2 | 0.454 | 563.7 | 80.9 | 11.014 | 1.499 | 5.505 | 0.129 | 8.57 |
| 64 | 10 | sqlite-memory+journal-memory | 16 | 2 | 0.337 | 760.1 | 94.5 | 10.968 | 8.285 | 25.166 | 0.101 | 11.56 |

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
