import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_stores as run  # noqa: E402


def make_config(
    layout: str = "shared_file",
    mode: str = "point",
    callers: int = 32,
    batch_items: int = 256,
    queue_capacity: int = 64,
    read_many_size: int | None = None,
    write_many_size: int | None = None,
) -> dict[str, object]:
    if mode == "batched":
        mode_obj: dict[str, object] = {
            "kind": "batched",
            "reads": True,
            "writes": True,
            "queue_capacity": queue_capacity,
            "max_items": batch_items,
        }
    elif mode == "bulk":
        mode_obj = {"kind": "bulk", "size": 32}
    else:
        mode_obj = {"kind": "point"}

    return {
        "layout": layout,
        "mode": mode_obj,
        "callers": callers,
        "read_concurrency": 4,
        "read_many_size": read_many_size,
        "write_many_size": write_many_size,
        "max_attempts": 1024,
        "force_conflicts": False,
        "trace_writes": False,
    }


def sample_report(
    ops_per_sec: list[float],
    p50_ms: list[float],
    p95_ms: list[float],
    matrix: dict[str, object] | None = None,
    config: dict[str, object] | None = None,
) -> dict[str, object]:
    cfg = config or make_config()
    trials = []
    for ops, p50, p95 in zip(ops_per_sec, p50_ms, p95_ms):
        trials.append(
            {
                "config": cfg,
                "phases": [
                    {
                        "name": "populate",
                        "timing": "setup",
                        "operations_per_second": 9999.0,
                        "operations": [
                            {"role": "source", "kind": "create", "p50_ms": 0.1, "p95_ms": 0.2}
                        ],
                    },
                    {
                        "name": "bench",
                        "timing": "benchmark",
                        "operations_per_second": ops,
                        "operations": [
                            {"role": "source", "kind": "read", "p50_ms": p50, "p95_ms": p95}
                        ],
                    },
                ],
            }
        )
    entry: dict[str, object] = {"config": cfg, "trials": trials}
    if matrix is not None:
        entry["matrix"] = matrix
    return {"workload": "sample.toml", "runs": [entry]}


class RunScriptTests(unittest.TestCase):
    def test_split_args(self) -> None:
        script_args, passthrough = run.split_args(
            ["create-read", "--save", "out", "--", "--layout", "memory", "--repetitions", "3"]
        )
        self.assertEqual(script_args, ["create-read", "--save", "out"])
        self.assertEqual(passthrough, ["--layout", "memory", "--repetitions", "3"])

    def test_resolve_workloads(self) -> None:
        all_workloads = run.resolve_workloads([], None)
        self.assertEqual(
            [name for name, _ in all_workloads],
            ["create-race", "create-read", "hot-key", "mixed"],
        )
        named = run.resolve_workloads(["hot-key"], None)
        self.assertEqual(len(named), 1)
        self.assertEqual(named[0][0], "hot-key")
        with self.assertRaises(FileNotFoundError):
            run.resolve_workloads(["does-not-exist"], None)

    def test_flatten_config_handles_all_modes(self) -> None:
        point = run.flatten_config(make_config(mode="point"))
        self.assertEqual(point["mode"], "point")
        self.assertEqual(point["batch_items"], "-")

        bulk = run.flatten_config(make_config(mode="bulk"))
        self.assertEqual(bulk["mode"], "bulk")
        self.assertEqual(bulk["bulk_size"], "32")

        batched = run.flatten_config(make_config(mode="batched", batch_items=128))
        self.assertEqual(batched["mode"], "batched")
        self.assertEqual(batched["batch_items"], "128")
        self.assertEqual(batched["queue_capacity"], "64")

    def test_extract_rows_filters_setup_and_computes_median_and_variance(self) -> None:
        single = run.extract_rows(sample_report([100.0], [1.0], [2.0]))
        self.assertEqual(len(single), 1)
        self.assertEqual(single[0].trials, 1)
        self.assertAlmostEqual(single[0].ops_per_sec.median, 100.0)
        self.assertIsNone(single[0].ops_per_sec.variance)

        multi = run.extract_rows(
            sample_report(
                [100.0, 200.0, 150.0],
                [1.0, 3.0, 2.0],
                [2.0, 6.0, 4.0],
                matrix={"mode": "batched", "callers": 32},
                config=make_config(mode="batched", callers=32),
            )
        )
        self.assertEqual(len(multi), 1)
        self.assertEqual(multi[0].trials, 3)
        self.assertAlmostEqual(multi[0].ops_per_sec.median, 150.0)
        self.assertAlmostEqual(multi[0].ops_per_sec.variance or 0.0, 2500.0)
        self.assertAlmostEqual(multi[0].p50_ms.median, 2.0)
        self.assertAlmostEqual(multi[0].p50_ms.variance or 0.0, 1.0)
        self.assertAlmostEqual(multi[0].p95_ms.median, 4.0)
        self.assertAlmostEqual(multi[0].p95_ms.variance or 0.0, 4.0)

    def test_render_table_uses_consistent_matrix_keys_across_all_rows(self) -> None:
        r1 = sample_report(
            [100.0],
            [1.0],
            [2.0],
            matrix={"layout": "shared-file", "mode": "point"},
            config=make_config(layout="shared_file", mode="point"),
        )["runs"][0]
        r2 = sample_report(
            [200.0],
            [0.5],
            [1.0],
            matrix={"mode": "batched", "read_many_size": 8, "write_many_size": 8},
            config=make_config(
                layout="shared_file", mode="batched", read_many_size=8, write_many_size=8
            ),
        )["runs"][0]
        rows = run.extract_rows({"workload": "mixed.toml", "runs": [r1, r2]})
        table = run.render_table("mixed", rows)
        self.assertIn(
            "vars: L=layout, M=mode, B=batch_items, Q=queue_capacity, R=read_many_size, W=write_many_size",
            table,
        )
        self.assertIn(
            "L=shared_file, M=point, B=-, Q=-, R=none, W=none",
            table,
        )
        self.assertIn(
            "L=shared_file, M=batched, B=256, Q=64, R=8, W=8",
            table,
        )

    def test_build_key_labels_abbreviates_only_above_three_keys(self) -> None:
        labels, legend = run.build_key_labels(["layout", "mode", "callers"])
        self.assertEqual(labels, {"layout": "layout", "mode": "mode", "callers": "callers"})
        self.assertIsNone(legend)

        labels, legend = run.build_key_labels(
            [
                "layout",
                "mode",
                "batch_items",
                "queue_capacity",
                "read_many_size",
                "write_many_size",
                "write_other_size",
            ]
        )
        self.assertEqual(
            labels,
            {
                "layout": "L",
                "mode": "M",
                "batch_items": "B",
                "queue_capacity": "Q",
                "read_many_size": "R",
                "write_many_size": "W1",
                "write_other_size": "W2",
            },
        )
        self.assertEqual(
            legend,
            "L=layout, M=mode, B=batch_items, Q=queue_capacity, R=read_many_size, W1=write_many_size, W2=write_other_size",
        )

    def test_multi_row_runs_insert_separator_lines(self) -> None:
        cfg1 = make_config(mode="point")
        cfg2 = make_config(mode="batched")
        data = {
            "workload": "multi.toml",
            "runs": [
                {
                    "config": cfg1,
                    "trials": [
                        {
                            "config": cfg1,
                            "phases": [
                                {
                                    "name": "p1",
                                    "timing": "benchmark",
                                    "operations_per_second": 100.0,
                                    "operations": [
                                        {
                                            "role": "source",
                                            "kind": "create",
                                            "p50_ms": 1.0,
                                            "p95_ms": 2.0,
                                        },
                                        {
                                            "role": "source",
                                            "kind": "read",
                                            "p50_ms": 0.5,
                                            "p95_ms": 1.0,
                                        },
                                    ],
                                }
                            ],
                        }
                    ],
                },
                {
                    "config": cfg2,
                    "trials": [
                        {
                            "config": cfg2,
                            "phases": [
                                {
                                    "name": "p1",
                                    "timing": "benchmark",
                                    "operations_per_second": 200.0,
                                    "operations": [
                                        {
                                            "role": "source",
                                            "kind": "create",
                                            "p50_ms": 0.4,
                                            "p95_ms": 0.8,
                                        },
                                        {
                                            "role": "source",
                                            "kind": "read",
                                            "p50_ms": 0.2,
                                            "p95_ms": 0.4,
                                        },
                                    ],
                                }
                            ],
                        }
                    ],
                },
            ],
        }
        table = run.render_table("multi", run.extract_rows(data))
        sep_lines = [line for line in table.splitlines() if "-+-" in line and set(line) <= {"-", "+"}]
        # One separator after header + one separator between the two 2-row runs.
        self.assertEqual(len(sep_lines), 2)

    def test_baseline_mismatch_on_default_config_shows_na(self) -> None:
        curr = run.extract_rows(
            sample_report([120.0], [1.0], [2.0], config=make_config(callers=32))
        )
        base = run.extract_rows(
            sample_report([100.0], [2.0], [4.0], config=make_config(callers=16))
        )
        compared = run.render_table("hot-key", curr, base)
        self.assertIn("n/a", compared)
        self.assertIn("callers=32", compared)

    def test_compare_only_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_dir = root / "base"
            curr_dir = root / "curr"
            base_dir.mkdir()
            curr_dir.mkdir()
            (base_dir / "hot-key.json").write_text(
                json.dumps(sample_report([100.0], [2.0], [4.0])), encoding="utf-8"
            )
            (curr_dir / "hot-key.json").write_text(
                json.dumps(sample_report([150.0], [1.0], [2.0])), encoding="utf-8"
            )
            out_buf = io.StringIO()
            err_buf = io.StringIO()
            with redirect_stdout(out_buf), redirect_stderr(err_buf):
                rc = run.main(["--compare-only", str(curr_dir), "--baseline", str(base_dir)])
            self.assertEqual(rc, 0)
            out = out_buf.getvalue()
            self.assertIn("=== hot-key ===", out)
            self.assertIn("+50.0%", out)
            self.assertIn("-50.0%", out)
            self.assertIn("[run_stores] workload (1/1): hot-key", err_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
