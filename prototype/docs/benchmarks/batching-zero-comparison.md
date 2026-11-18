Medians within each revision; latency p95 values are per-run histogram upper bounds.

| Backend | Products | Delay ms | Workers | Control s | Batched s | Speedup | Result wait p95: control / batched ms | Batched coord % | Mean batch | Append syncs: control / batched | CAS commits: batched |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sqlite-file+journal-file | 64 | 0 | 1 | 5.236 | 4.739 | 1.10 | 0.082 / 0.082 | 99.8 | 1.00 | 769 / 642 | 448 |
| sqlite-file+journal-file | 64 | 0 | 4 | 5.305 | 2.129 | 2.49 | 75.497 / 25.166 | 99.9 | 2.61 | 769 / 289 | 253 |
| sqlite-file+journal-file | 64 | 0 | 16 | 5.299 | 0.580 | 9.13 | 369.099 / 27.263 | 99.8 | 9.85 | 769 / 77 | 113 |
| sqlite-memory+journal-memory | 64 | 0 | 1 | 0.275 | 0.249 | 1.11 | 0.037 / 0.037 | 99.1 | 1.00 | 0 / 0 | 448 |
| sqlite-memory+journal-memory | 64 | 0 | 4 | 0.274 | 0.062 | 4.40 | 5.767 / 1.311 | 99.3 | 3.01 | 0 / 0 | 217 |
| sqlite-memory+journal-memory | 64 | 0 | 16 | 0.315 | 0.029 | 10.87 | 27.263 / 1.704 | 98.8 | 11.13 | 0 / 0 | 102 |

Control append-sync counts are inferred from its one-sync-per-record implementation; batched sync and CAS commit counts are measured. CAS commits exclude configuration, migration, deletion, and uncertain outcomes. Batch collection adds no intentional delay.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
