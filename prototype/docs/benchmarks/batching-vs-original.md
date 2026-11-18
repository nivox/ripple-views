Medians within each revision; latency p95 values are per-run histogram upper bounds.

| Backend | Products | Delay ms | Workers | Control s | Batched s | Speedup | Result wait p95: control / batched ms | Batched coord % | Mean batch | Append syncs: control / batched | CAS commits: batched |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite-file+journal-file | 64 | 10 | 1 | 8.794 | 8.268 | 1.06 | 0.115 / 0.135 | 65.2 | 1.00 | 769 / 642 | 448 |
| sqlite-file+journal-file | 64 | 10 | 2 | 5.257 | 4.938 | 1.06 | 13.107 / 11.534 | 80.9 | 1.47 | 769 / 470 | 358 |
| sqlite-file+journal-file | 64 | 10 | 4 | 5.282 | 2.352 | 2.25 | 62.915 / 12.583 | 89.6 | 2.40 | 769 / 282 | 236 |
| sqlite-file+journal-file | 64 | 10 | 8 | 5.248 | 1.253 | 4.19 | 150.995 / 14.680 | 93.9 | 4.38 | 769 / 158 | 162 |
| sqlite-file+journal-file | 64 | 10 | 16 | 5.268 | 0.666 | 7.91 | 335.544 / 16.253 | 98.1 | 8.00 | 769 / 90 | 120 |
| sqlite-memory+journal-memory | 64 | 10 | 1 | 3.893 | 3.925 | 0.99 | 0.106 / 0.119 | 26.5 | 1.00 | 0 / 0 | 448 |
| sqlite-memory+journal-memory | 64 | 10 | 2 | 1.934 | 1.797 | 1.08 | 5.505 / 1.901 | 27.1 | 1.38 | 0 / 0 | 373 |
| sqlite-memory+journal-memory | 64 | 10 | 4 | 0.904 | 0.909 | 0.99 | 3.801 / 3.539 | 37.6 | 1.75 | 0 / 0 | 302 |
| sqlite-memory+journal-memory | 64 | 10 | 8 | 0.454 | 0.454 | 1.00 | 5.505 / 3.539 | 46.6 | 2.34 | 0 / 0 | 252 |
| sqlite-memory+journal-memory | 64 | 10 | 16 | 0.337 | 0.241 | 1.40 | 25.166 / 3.670 | 53.7 | 3.76 | 0 / 0 | 172 |

Control append-sync counts are inferred from its one-sync-per-record implementation; batched sync and CAS commit counts are measured. CAS commits exclude configuration, migration, deletion, and uncertain outcomes. Batch collection adds no intentional delay.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
