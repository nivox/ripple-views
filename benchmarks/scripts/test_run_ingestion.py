import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_ingestion  # noqa: E402


class RunIngestionTests(unittest.TestCase):
    def test_extract_and_render(self) -> None:
        sample = {
            "runs": [
                {
                    "matrix": {"store_mode": "batched", "callers": 16},
                    "config": {
                        "layout": "shared-file",
                        "store_mode": {
                            "kind": "batched",
                            "reads": True,
                            "writes": True,
                            "queue_capacity": 64,
                            "max_items": 256,
                        },
                        "ingestor": "default",
                        "callers": 16,
                        "call_batch_size": 1,
                        "max_cas_retries": 1024,
                        "trace_writes": False,
                    },
                    "trials": [
                        {
                            "phases": [
                                {
                                    "name": "distinct",
                                    "timing": "benchmark",
                                    "changes_completed": 1000,
                                    "changes_per_second": 5000.0,
                                    "p50_ms": 1.2,
                                    "p95_ms": 2.4,
                                    "p99_ms": 3.1,
                                    "native_calls": {
                                        "source": {"write_conflicts": 0, "write_items": 500},
                                        "view": {"write_conflicts": 2, "write_items": 500},
                                    },
                                }
                            ]
                        }
                    ],
                }
            ]
        }
        rows = run_ingestion.extract_rows(sample)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].conflicts.median, 2.0)
        self.assertEqual(rows[0].writes_per_chg.median, 1.0)
        table = run_ingestion.render_table("sample", rows)
        self.assertIn("=== sample ===", table)
        self.assertIn("5,000.0", table)


if __name__ == "__main__":
    unittest.main()
