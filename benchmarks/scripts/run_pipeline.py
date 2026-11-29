#!/usr/bin/env python3
"""Run full-cycle pipeline benchmarks, format tables, and compare against a baseline."""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
WORKLOADS_DIR = REPO_ROOT / "benchmarks" / "workloads" / "pipeline"
BENCHMARKS_MANIFEST = REPO_ROOT / "benchmarks" / "Cargo.toml"

CANONICAL_CONFIG_KEYS = [
    "layout",
    "store_mode",
    "callers",
    "resolver_workers",
    "materializer_workers",
    "resolver_batch_size",
    "materializer_batch_size",
    "resolver_latency_ms",
    "materializer_latency_ms",
    "max_ready_sources",
    "max_ready_views",
    "specialize_workers",
    "poisoned_projects",
    "coalesce_demands",
    "coalescer_max_tracked_keys",
    "coalescer_max_wave_keys",
    "gc_interval_ms",
]


@dataclass(frozen=True)
class MetricSummary:
    median: float


@dataclass(frozen=True)
class AggregatedRow:
    run_index: int
    flat_config: dict[str, str]
    matrix_keys_present: frozenset[str]
    phase: str
    trials: int
    chg_per_sec: MetricSummary
    res_per_sec: MetricSummary
    ref_per_sec: MetricSummary
    e2e_p50_ms: MetricSummary
    e2e_p95_ms: MetricSummary
    scans: MetricSummary
    conflicts: MetricSummary
    ref_per_chg: MetricSummary

    @property
    def match_key(self) -> tuple[tuple[tuple[str, str], ...], str]:
        return (tuple(sorted(self.flat_config.items())), self.phase)


def split_args(argv: list[str]) -> tuple[list[str], list[str]]:
    if "--" in argv:
        idx = argv.index("--")
        return argv[:idx], argv[idx + 1 :]
    return argv, []


def parse_args(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    script_argv, passthrough = split_args(argv)
    parser = argparse.ArgumentParser(
        description="Run pipeline benchmark workloads and format/compare results."
    )
    parser.add_argument(
        "workloads",
        nargs="*",
        help="Workload names (e.g. steady-state) or .toml/.json paths. Defaults to all.",
    )
    parser.add_argument("--save", type=Path, help="Directory to save raw JSON results.")
    parser.add_argument("--baseline", type=Path, help="Baseline directory for comparison.")
    parser.add_argument("--compare-only", type=Path, help="Compare saved JSON without running.")
    parser.add_argument("--debug", action="store_true", help="Build and run debug binary.")
    args = parser.parse_args(script_argv)
    if args.compare_only is not None and (args.save is not None or passthrough):
        parser.error("--compare-only cannot be used with --save or passthrough flags")
    return args, passthrough


def resolve_workloads(requested: list[str], compare_dir: Path | None) -> list[tuple[str, Path]]:
    if compare_dir is not None:
        if not requested:
            paths = sorted(compare_dir.glob("*.json"))
            if not paths:
                raise FileNotFoundError(f"No .json files found in {compare_dir}")
            return [(p.stem, p) for p in paths]
        return [(Path(item).stem, compare_dir / f"{Path(item).stem}.json") for item in requested]

    if not requested:
        paths = sorted(WORKLOADS_DIR.glob("*.toml"))
        if not paths:
            raise FileNotFoundError(f"No .toml workloads found in {WORKLOADS_DIR}")
        return [(p.stem, p) for p in paths]

    resolved = []
    for item in requested:
        candidate = Path(item)
        if candidate.is_file():
            resolved.append((candidate.stem, candidate))
            continue
        named = WORKLOADS_DIR / (item if item.endswith(".toml") else f"{item}.toml")
        if named.is_file():
            resolved.append((named.stem, named))
            continue
        raise FileNotFoundError(f"Unknown workload {item!r}")
    return resolved


def build_pipeline(debug: bool) -> Path:
    cmd = [
        "cargo",
        "build",
        "--locked",
        "--manifest-path",
        str(BENCHMARKS_MANIFEST),
        "--bin",
        "pipeline",
    ]
    if not debug:
        cmd.append("--release")
    subprocess.run(cmd, check=True)
    profile = "debug" if debug else "release"
    return REPO_ROOT / "benchmarks" / "target" / profile / "pipeline"


def run_pipeline(binary: Path, workload_path: Path, passthrough: list[str]) -> str:
    cmd = [str(binary), "--workload", str(workload_path), *passthrough]
    proc = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, text=True)
    return proc.stdout


def flatten_config(config: dict[str, Any] | None) -> dict[str, str]:
    if not config:
        return {}
    mode_obj = config.get("store_mode", {})
    kind = mode_obj.get("kind", "batched")
    if kind == "batched":
        reads = mode_obj.get("reads", True)
        writes = mode_obj.get("writes", True)
        mode_name = (
            "batched"
            if (reads and writes)
            else ("batched-read" if reads else ("batched-write" if writes else "batched-none"))
        )
    else:
        mode_name = str(kind)
    return {
        "layout": str(config.get("layout", "unknown")),
        "store_mode": mode_name,
        "callers": str(config.get("callers", "")),
        "resolver_workers": str(config.get("resolver_workers", "")),
        "materializer_workers": str(config.get("materializer_workers", "")),
        "resolver_batch_size": str(config.get("resolver_batch_size", "")),
        "materializer_batch_size": str(config.get("materializer_batch_size", "")),
        "resolver_latency_ms": str(config.get("resolver_latency_ms", "0")),
        "materializer_latency_ms": str(config.get("materializer_latency_ms", "0")),
        "max_ready_sources": str(config.get("max_ready_sources", "")),
        "max_ready_views": str(config.get("max_ready_views", "")),
        "specialize_workers": "true" if config.get("specialize_workers") else "false",
        "poisoned_projects": str(config.get("poisoned_projects", "0")),
        "coalesce_demands": "true" if config.get("coalesce_demands", False) else "false",
        "coalescer_max_tracked_keys": str(config.get("coalescer_max_tracked_keys", "4096")),
        "coalescer_max_wave_keys": str(config.get("coalescer_max_wave_keys", "256")),
        "gc_interval_ms": str(config.get("gc_interval_ms", "0")),
    }


def summarize(values: list[float]) -> MetricSummary:
    return MetricSummary(median=statistics.median(values))


def extract_rows(data: dict[str, Any]) -> list[AggregatedRow]:
    rows: list[AggregatedRow] = []
    for run_index, run in enumerate(data.get("runs", [])):
        trials = run.get("trials", [])
        if not trials:
            continue
        raw_config = run.get("config") or trials[0].get("config")
        flat_cfg = flatten_config(raw_config)
        matrix_keys = frozenset((run.get("matrix") or {}).keys())

        grouped: dict[str, dict[str, list[float]]] = {}
        order: list[str] = []
        for trial in trials:
            for phase in trial.get("phases", []):
                if phase.get("timing") != "benchmark":
                    continue
                pname = phase["name"]
                if pname not in grouped:
                    grouped[pname] = {
                        "chg_s": [],
                        "res_s": [],
                        "ref_s": [],
                        "p50": [],
                        "p95": [],
                        "scans": [],
                        "conflicts": [],
                        "ref_chg": [],
                    }
                    order.append(pname)
                nc = phase["native_calls"]
                src = nc["source"]
                view = nc["view"]
                grouped[pname]["chg_s"].append(float(phase["changes_per_second"]))
                grouped[pname]["res_s"].append(float(phase["resolutions_per_second"]))
                grouped[pname]["ref_s"].append(float(phase["refreshes_per_second"]))
                grouped[pname]["p50"].append(float(phase["e2e_latest_p50_ms"]))
                grouped[pname]["p95"].append(float(phase["e2e_latest_p95_ms"]))
                grouped[pname]["scans"].append(float(src["scan_pending"] + view["scan_pending"]))
                grouped[pname]["conflicts"].append(
                    float(src["write_conflicts"] + view["write_conflicts"])
                )
                grouped[pname]["ref_chg"].append(float(phase["refreshes_per_change"]))

        for pname in order:
            m = grouped[pname]
            rows.append(
                AggregatedRow(
                    run_index=run_index,
                    flat_config=flat_cfg,
                    matrix_keys_present=matrix_keys,
                    phase=pname,
                    trials=len(m["chg_s"]),
                    chg_per_sec=summarize(m["chg_s"]),
                    res_per_sec=summarize(m["res_s"]),
                    ref_per_sec=summarize(m["ref_s"]),
                    e2e_p50_ms=summarize(m["p50"]),
                    e2e_p95_ms=summarize(m["p95"]),
                    scans=summarize(m["scans"]),
                    conflicts=summarize(m["conflicts"]),
                    ref_per_chg=summarize(m["ref_chg"]),
                )
            )
    return rows


def select_matrix_keys(
    rows: list[AggregatedRow], baseline_rows: list[AggregatedRow] | None
) -> list[str]:
    all_rows = rows + (baseline_rows or [])
    if not all_rows:
        return []
    explicit_keys: set[str] = set()
    varying_keys: set[str] = set()
    for r in all_rows:
        explicit_keys.update(r.matrix_keys_present)
    for key in CANONICAL_CONFIG_KEYS:
        values = {r.flat_config.get(key) for r in all_rows if key in r.flat_config}
        if len(values) > 1:
            varying_keys.add(key)
    union_keys = explicit_keys | varying_keys
    ordered = [k for k in CANONICAL_CONFIG_KEYS if k in union_keys]
    if not ordered:
        ordered = [k for k in ("layout", "store_mode", "callers") if k in all_rows[0].flat_config]
    return ordered


def fmt_delta(current: float, baseline: float | None) -> str:
    if baseline is None or baseline == 0.0:
        return "n/a"
    return f"{((current - baseline) / baseline) * 100.0:+.1f}%"


def render_table(
    workload_name: str,
    rows: list[AggregatedRow],
    baseline_rows: list[AggregatedRow] | None = None,
) -> str:
    lines = [f"=== {workload_name} ==="]
    if not rows:
        lines.append("(no benchmark phases)")
        return "\n".join(lines)

    matrix_keys = select_matrix_keys(rows, baseline_rows)
    base_map = {r.match_key: r for r in baseline_rows} if baseline_rows is not None else None

    if base_map is None:
        headers = [
            "matrix",
            "phase",
            "n",
            "chg/s",
            "res/s",
            "ref/s",
            "e2e p50 ms",
            "e2e p95 ms",
            "scans",
            "conflicts",
            "ref/chg",
        ]
        table_rows = [
            [
                ", ".join(f"{k}={r.flat_config.get(k, '?')}" for k in matrix_keys) or "default",
                r.phase,
                str(r.trials),
                f"{r.chg_per_sec.median:,.1f}",
                f"{r.res_per_sec.median:,.1f}",
                f"{r.ref_per_sec.median:,.1f}",
                f"{r.e2e_p50_ms.median:,.2f}",
                f"{r.e2e_p95_ms.median:,.2f}",
                f"{r.scans.median:,.0f}",
                f"{r.conflicts.median:,.0f}",
                f"{r.ref_per_chg.median:,.2f}",
            ]
            for r in rows
        ]
        right_align = set(range(2, len(headers)))
    else:
        headers = [
            "matrix",
            "phase",
            "chg/s",
            "base",
            "Δ%",
            "e2e p50",
            "Δ%",
            "e2e p95",
            "Δ%",
            "scans",
            "conflicts",
        ]
        table_rows = []
        for r in rows:
            b = base_map.get(r.match_key)
            table_rows.append(
                [
                    ", ".join(f"{k}={r.flat_config.get(k, '?')}" for k in matrix_keys) or "default",
                    r.phase,
                    f"{r.chg_per_sec.median:,.1f}",
                    f"{b.chg_per_sec.median:,.1f}" if b else "n/a",
                    fmt_delta(r.chg_per_sec.median, b.chg_per_sec.median if b else None),
                    f"{r.e2e_p50_ms.median:,.2f}",
                    fmt_delta(r.e2e_p50_ms.median, b.e2e_p50_ms.median if b else None),
                    f"{r.e2e_p95_ms.median:,.2f}",
                    fmt_delta(r.e2e_p95_ms.median, b.e2e_p95_ms.median if b else None),
                    f"{r.scans.median:,.0f}",
                    f"{r.conflicts.median:,.0f}",
                ]
            )
        right_align = set(range(2, len(headers)))

    widths = [len(h) for h in headers]
    for row in table_rows:
        for idx, cell in enumerate(row):
            widths[idx] = max(widths[idx], len(cell))

    def fmt_row(cells: list[str]) -> str:
        return " | ".join(
            c.rjust(widths[i]) if i in right_align else c.ljust(widths[i])
            for i, c in enumerate(cells)
        )

    sep = "-+-".join("-" * w for w in widths)
    has_multi = any(c > 1 for c in Counter(r.run_index for r in rows).values())
    lines.append(fmt_row(headers))
    lines.append(sep)
    for idx, row in enumerate(table_rows):
        if has_multi and idx > 0 and rows[idx].run_index != rows[idx - 1].run_index:
            lines.append(sep)
        lines.append(fmt_row(row))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    args, passthrough = parse_args(sys.argv[1:] if argv is None else argv)
    workloads = resolve_workloads(args.workloads, args.compare_only)
    if args.save is not None:
        args.save.mkdir(parents=True, exist_ok=True)
    binary = None if args.compare_only is not None else build_pipeline(args.debug)

    outputs: list[str] = []
    for idx, (name, path) in enumerate(workloads, start=1):
        print(
            f"[run_pipeline] workload ({idx}/{len(workloads)}): {name} ({path})",
            file=sys.stderr,
            flush=True,
        )
        if args.compare_only is not None:
            raw = path.read_text(encoding="utf-8")
        else:
            assert binary is not None
            raw = run_pipeline(binary, path, passthrough)
            if args.save is not None:
                (args.save / f"{name}.json").write_text(raw, encoding="utf-8")
        data = json.loads(raw)
        rows = extract_rows(data)
        baseline_rows = None
        if args.baseline is not None:
            bp = args.baseline / f"{name}.json"
            baseline_rows = extract_rows(json.loads(bp.read_text(encoding="utf-8"))) if bp.is_file() else []
        outputs.append(render_table(name, rows, baseline_rows))

    print("\n\n".join(outputs))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
