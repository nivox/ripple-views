Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.

| Products | Delay ms | Revision | Mode | Ops | Backend | Workers | Samples | Drain s | Tasks/s | Owner % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |
| ---: | ---: | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 10 | coordinator-doubling | concurrent | 1 | sqlite-file+journal-file | 16 | 5 | 0.808 | 317.0 | 2.3 | 11.202 | 10.016 | 18.874 | 17.853 | — |
| 64 | 10 | coordinator-doubling | concurrent | 1 | sqlite-memory+journal-memory | 16 | 5 | 0.273 | 938.0 | 10.5 | 10.759 | 0.784 | 2.621 | 1.173 | — |
| 64 | 10 | coordinator-doubling | concurrent | 2 | sqlite-file+journal-file | 16 | 5 | 0.952 | 268.8 | 3.2 | 11.200 | 6.399 | 20.972 | 24.903 | — |
| 64 | 10 | coordinator-doubling | concurrent | 2 | sqlite-memory+journal-memory | 16 | 5 | 0.260 | 986.0 | 11.2 | 10.902 | 0.218 | 0.590 | 0.956 | — |
| 64 | 10 | coordinator-doubling | concurrent | 4 | sqlite-file+journal-file | 16 | 5 | 1.354 | 189.1 | 2.7 | 11.147 | 7.369 | 27.263 | 38.486 | — |
| 64 | 10 | coordinator-doubling | concurrent | 4 | sqlite-memory+journal-memory | 16 | 5 | 0.255 | 1004.0 | 12.3 | 10.980 | 0.153 | 0.655 | 0.877 | — |
| 64 | 10 | coordinator-doubling | concurrent | 8 | sqlite-file+journal-file | 16 | 5 | 1.469 | 174.3 | 2.3 | 11.147 | 6.564 | 29.360 | 45.142 | — |
| 64 | 10 | coordinator-doubling | concurrent | 8 | sqlite-memory+journal-memory | 16 | 5 | 0.262 | 978.6 | 10.9 | 10.847 | 0.114 | 0.852 | 1.107 | — |
| 64 | 10 | coordinator-doubling | concurrent | 16 | sqlite-file+journal-file | 16 | 5 | 1.354 | 189.0 | 2.2 | 11.241 | 0.007 | 0.018 | 48.097 | — |
| 64 | 10 | coordinator-doubling | concurrent | 16 | sqlite-memory+journal-memory | 16 | 5 | 0.271 | 945.3 | 10.3 | 10.836 | 0.006 | 0.018 | 1.494 | — |
| 64 | 10 | coordinator-doubling | concurrent | 32 | sqlite-file+journal-file | 16 | 5 | 1.334 | 191.9 | 2.2 | 11.212 | 0.008 | 0.025 | 50.881 | — |
| 64 | 10 | coordinator-doubling | concurrent | 32 | sqlite-memory+journal-memory | 16 | 5 | 0.262 | 978.8 | 11.9 | 10.954 | 0.006 | 0.015 | 1.134 | — |
| 64 | 10 | coordinator-doubling | sequential | 1 | sqlite-file+journal-file | 16 | 5 | 0.672 | 381.1 | 98.1 | 11.233 | 8.587 | 14.680 | 15.676 | — |
| 64 | 10 | coordinator-doubling | sequential | 1 | sqlite-memory+journal-memory | 16 | 5 | 0.229 | 1119.9 | 54.4 | 11.063 | 0.896 | 2.884 | 0.759 | — |

Sequential owner occupancy includes awaited I/O; concurrent occupancy excludes it. Concurrent result application includes actor queueing, and batch durations overlap. Rows from different revisions or operation budgets are never pooled.
