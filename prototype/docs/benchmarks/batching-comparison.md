Medians within each revision; latency p95 values are per-run histogram upper bounds.

| Backend | Products | Delay ms | Workers | Control s | Batched s | Speedup | Result wait p95: control / batched ms | Batched coord % | Mean batch | Append syncs: control / batched | CAS commits: batched |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite-file+journal-file | 64 | 10 | 1 | 8.777 | 8.268 | 1.06 | 0.111 / 0.135 | 65.2 | 1.00 | 769 / 642 | 448 |
| sqlite-file+journal-file | 64 | 10 | 2 | 5.306 | 4.938 | 1.07 | 13.107 / 11.534 | 80.9 | 1.47 | 769 / 470 | 358 |
| sqlite-file+journal-file | 64 | 10 | 4 | 5.257 | 2.352 | 2.23 | 60.817 / 12.583 | 89.6 | 2.40 | 769 / 282 | 236 |
| sqlite-file+journal-file | 64 | 10 | 8 | 5.292 | 1.253 | 4.22 | 150.995 / 14.680 | 93.9 | 4.38 | 769 / 158 | 162 |
| sqlite-file+journal-file | 64 | 10 | 16 | 5.297 | 0.666 | 7.95 | 335.544 / 16.253 | 98.1 | 8.00 | 769 / 90 | 120 |
| sqlite-memory+journal-memory | 64 | 10 | 1 | 3.943 | 3.925 | 1.00 | 0.115 / 0.119 | 26.5 | 1.00 | 0 / 0 | 448 |
| sqlite-memory+journal-memory | 64 | 10 | 2 | 1.991 | 1.797 | 1.11 | 6.291 / 1.901 | 27.1 | 1.38 | 0 / 0 | 373 |
| sqlite-memory+journal-memory | 64 | 10 | 4 | 0.914 | 0.909 | 1.01 | 4.325 / 3.539 | 37.6 | 1.75 | 0 / 0 | 302 |
| sqlite-memory+journal-memory | 64 | 10 | 8 | 0.470 | 0.454 | 1.04 | 10.224 / 3.539 | 46.6 | 2.34 | 0 / 0 | 252 |
| sqlite-memory+journal-memory | 64 | 10 | 16 | 0.362 | 0.241 | 1.50 | 28.312 / 3.670 | 53.7 | 3.76 | 0 / 0 | 172 |

Control append-sync counts are inferred from its one-sync-per-record implementation; batched sync and CAS commit counts are measured. CAS commits exclude configuration, migration, deletion, and uncertain outcomes. Batch collection adds no intentional delay.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
