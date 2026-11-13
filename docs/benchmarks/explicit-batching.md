Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Backend | Workers | Samples | Drain s | Tasks/s | Coord % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 10 | sqlite-file+journal-file | 1 | 2 | 8.268 | 31.0 | 65.2 | 11.164 | 0.095 | 0.135 | 15.203 | 1.00 |
| 64 | 10 | sqlite-file+journal-file | 2 | 2 | 4.938 | 52.4 | 80.9 | 11.186 | 2.424 | 11.534 | 19.615 | 1.69 |
| 64 | 10 | sqlite-file+journal-file | 4 | 2 | 2.352 | 108.8 | 89.6 | 11.175 | 4.889 | 12.583 | 15.188 | 3.52 |
| 64 | 10 | sqlite-file+journal-file | 8 | 2 | 1.253 | 204.9 | 93.9 | 11.206 | 6.625 | 14.680 | 15.496 | 6.62 |
| 64 | 10 | sqlite-file+journal-file | 16 | 2 | 0.666 | 384.4 | 98.1 | 11.150 | 9.154 | 16.253 | 15.155 | 12.42 |
| 64 | 10 | sqlite-memory+journal-memory | 1 | 2 | 3.925 | 65.2 | 26.5 | 11.176 | 0.105 | 0.119 | 0.741 | 1.00 |
| 64 | 10 | sqlite-memory+journal-memory | 2 | 2 | 1.797 | 142.5 | 27.1 | 11.154 | 0.312 | 1.901 | 0.805 | 2.18 |
| 64 | 10 | sqlite-memory+journal-memory | 4 | 2 | 0.909 | 281.8 | 37.6 | 11.128 | 0.565 | 3.539 | 0.767 | 4.32 |
| 64 | 10 | sqlite-memory+journal-memory | 8 | 2 | 0.454 | 563.9 | 46.6 | 11.118 | 0.754 | 3.539 | 0.679 | 8.65 |
| 64 | 10 | sqlite-memory+journal-memory | 16 | 2 | 0.241 | 1065.5 | 53.7 | 11.057 | 1.337 | 3.670 | 0.894 | 16.33 |

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
