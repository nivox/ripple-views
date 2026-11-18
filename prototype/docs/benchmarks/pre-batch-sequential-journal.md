Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Backend | Workers | Samples | Drain s | Tasks/s | Coord % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 10 | sqlite-file+journal-file | 1 | 2 | 8.777 | 29.2 | 67.2 | 11.162 | 0.078 | 0.111 | 14.979 | 1.00 |
| 64 | 10 | sqlite-file+journal-file | 2 | 2 | 5.306 | 48.3 | 99.7 | 11.121 | 7.628 | 13.107 | 13.200 | 1.65 |
| 64 | 10 | sqlite-file+journal-file | 4 | 2 | 5.257 | 48.7 | 99.7 | 11.119 | 44.150 | 60.817 | 12.985 | 1.67 |
| 64 | 10 | sqlite-file+journal-file | 8 | 2 | 5.292 | 48.4 | 99.7 | 11.124 | 118.663 | 150.995 | 13.053 | 1.66 |
| 64 | 10 | sqlite-file+journal-file | 16 | 2 | 5.297 | 48.3 | 99.7 | 11.123 | 264.514 | 335.544 | 13.040 | 1.66 |
| 64 | 10 | sqlite-memory+journal-memory | 1 | 2 | 3.943 | 64.9 | 26.9 | 11.174 | 0.085 | 0.115 | 0.750 | 1.00 |
| 64 | 10 | sqlite-memory+journal-memory | 2 | 2 | 1.991 | 128.6 | 40.4 | 11.111 | 1.246 | 6.291 | 0.393 | 1.98 |
| 64 | 10 | sqlite-memory+journal-memory | 4 | 2 | 0.914 | 280.1 | 60.4 | 11.055 | 0.943 | 4.325 | 0.218 | 4.31 |
| 64 | 10 | sqlite-memory+journal-memory | 8 | 2 | 0.470 | 545.2 | 83.4 | 11.023 | 1.844 | 10.224 | 0.147 | 8.40 |
| 64 | 10 | sqlite-memory+journal-memory | 16 | 2 | 0.362 | 708.6 | 94.5 | 10.998 | 9.750 | 28.312 | 0.110 | 10.91 |

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
