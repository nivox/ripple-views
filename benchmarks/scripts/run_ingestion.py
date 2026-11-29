#!/usr/bin/env python3
"""Run ingestion benchmarks, format human-readable tables, and compare against a baseline."""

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
WORKLOADS_DIR = REPO_ROOT / "benchmarks" / "workloads" / "ingestion"
BENCHMARKS_MANIFEST = REPO_ROOT / "benchmarks" / "Cargo.toml"

CANONICAL_CONFIG_KEYS = [
    "layout",
    "store_mode",
    "ingestor",
    "callers",
    "call_batch_size",
    "read_concurrency",
    "batch_items",
    "queue_capacity",
    "max_cas_retries",
    "coalesce_demands",
    "coalescer_max_tracked_keys",
    "coalescer_max_wave_keys",
    "trace_writes",
]


@dataclass(frozen=True)
class MetricSummary:
    median: float
    variance: float | None


@dataclass(frozen=True)
class AggregatedRow:
    run_index: int
    flat_config: dict[str, str]
    matrix_keys_present: frozenset[str]
    phase: str
    trials: int
    chg_per_sec: MetricSummary
    p50_ms: MetricSummary
    p95_ms: MetricSummary
    p99_ms: MetricSummary
    conflicts: MetricSummary
    writes_per_chg: MetricSummary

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
        description="Run ingestion benchmark workloads and format/compare results."
    )
    parser.add_argument(
        "workloads",
        nargs="*",
        help="Workload names (e.g. single-project-single-entity) or .toml/.json paths. Defaults to all.",
    )
    parser.add_argument(
        "--save",
        type=Path,
        help="Directory to save raw JSON results (<workload>.json).",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        help="Directory containing baseline <workload>.json files for comparison.",
    )
    parser.add_argument(
        "--compare-only",
        type=Path,
        help="Skip running benchmarks; load current <workload>.json files from this directory.",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Build and run the debug ingestion binary instead of --release.",
    )
    args = parser.parse_args(script_argv)
    if args.compare_only is not None:
        if args.save is not None:
            parser.error("--compare-only cannot be used with --save")
        if passthrough:
            parser.error("--compare-only cannot be used with passthrough ingestion arguments")
    return args, passthrough


def resolve_workloads(
    requested: list[str],
    compare_dir: Path | None,
    workloads_dir: Path = WORKLOADS_DIR,
) -> list[tuple[str, Path]]:
    if compare_dir is not None:
        if not requested:
            paths = sorted(compare_dir.glob("*.json"))
            if not paths:
                raise FileNotFoundError(f"No .json files found in {compare_dir}")
            return [(p.stem, p) for p in paths]
        resolved: list[tuple[str, Path]] = []
        for item in requested:
            candidate = Path(item)
            if candidate.suffix == ".json" and candidate.is_file():
                resolved.append((candidate.stem, candidate))
            else:
                stem = candidate.stem if candidate.suffix == ".toml" else item
                json_path = compare_dir / f"{stem}.json"
                if not json_path.is_file():
                    raise FileNotFoundError(f"Missing saved result {json_path}")
                resolved.append((stem, json_path))
        return resolved

    if not requested:
        paths = sorted(workloads_dir.glob("*.toml"))
        if not paths:
            raise FileNotFoundError(f"No .toml workloads found in {workloads_dir}")
        return [(p.stem, p) for p in paths]

    resolved = []
    for item in requested:
        candidate = Path(item)
        if candidate.is_file():
            resolved.append((candidate.stem, candidate))
            continue
        named = workloads_dir / (item if item.endswith(".toml") else f"{item}.toml")
        if named.is_file():
            resolved.append((named.stem, named))
            continue
        raise FileNotFoundError(f"Unknown workload {item!r} (checked {candidate} and {named})")
    return resolved


def build_ingestion(debug: bool) -> Path:
    cmd = [
        "cargo",
        "build",
        "--locked",
        "--manifest-path",
        str(BENCHMARKS_MANIFEST),
        "--bin",
        "ingestion",
    ]
    if not debug:
        cmd.append("--release")
    subprocess.run(cmd, check=True)
    profile = "debug" if debug else "release"
    return REPO_ROOT / "benchmarks" / "target" / profile / "ingestion"


def run_ingestion(binary: Path, workload_path: Path, passthrough: list[str]) -> str:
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
        if reads and writes:
            mode_name = "batched"
        elif reads and not writes:
            mode_name = "batched-read"
        elif writes and not reads:
            mode_name = "batched-write"
        else:
            mode_name = "batched-none"
        batch_items = str(mode_obj.get("max_items", "-"))
        queue_capacity = str(mode_obj.get("queue_capacity", "-"))
    else:
        mode_name = str(kind)
        batch_items = "-"
        queue_capacity = "-"

    def opt_str(val: Any, default: str) -> str:
        return default if val is None else str(val)

    return {
        "layout": str(config.get("layout", "unknown")),
        "store_mode": mode_name,
        "ingestor": str(config.get("ingestor", "default")),
        "callers": str(config.get("callers", "")),
        "call_batch_size": str(config.get("call_batch_size", "1")),
        "read_concurrency": opt_str(config.get("read_concurrency"), "default"),
        "batch_items": batch_items,
        "queue_capacity": queue_capacity,
        "max_cas_retries": str(config.get("max_cas_retries", "")),
        "coalesce_demands": "true" if config.get("coalesce_demands", False) else "false",
        "coalescer_max_tracked_keys": opt_str(config.get("coalescer_max_tracked_keys"), "4096"),
        "coalescer_max_wave_keys": opt_str(config.get("coalescer_max_wave_keys"), "256"),
        "trace_writes": "true" if config.get("trace_writes") else "false",
    }


def summarize(values: list[float]) -> MetricSummary:
    return MetricSummary(
        median=statistics.median(values),
        variance=statistics.variance(values) if len(values) >= 2 else None,
    )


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
                phase_name = phase["name"]
                if phase_name not in grouped:
                    grouped[phase_name] = {
                        "chg_s": [],
                        "p50": [],
                        "p95": [],
                        "p99": [],
                        "conflicts": [],
                        "writes_chg": [],
                    }
                    order.append(phase_name)
                nc = phase["native_calls"]
                src = nc["source"]
                view = nc["view"]
                total_conflicts = float(src["write_conflicts"] + view["write_conflicts"])
                total_write_items = float(src["write_items"] + view["write_items"])
                changes = float(phase["changes_completed"])
                grouped[phase_name]["chg_s"].append(float(phase["changes_per_second"]))
                grouped[phase_name]["p50"].append(float(phase["p50_ms"]))
                grouped[phase_name]["p95"].append(float(phase["p95_ms"]))
                grouped[phase_name]["p99"].append(float(phase["p99_ms"]))
                grouped[phase_name]["conflicts"].append(total_conflicts)
                grouped[phase_name]["writes_chg"].append(
                    total_write_items / changes if changes > 0 else 0.0
                )

        for phase_name in order:
            m = grouped[phase_name]
            rows.append(
                AggregatedRow(
                    run_index=run_index,
                    flat_config=flat_cfg,
                    matrix_keys_present=matrix_keys,
                    phase=phase_name,
                    trials=len(m["chg_s"]),
                    chg_per_sec=summarize(m["chg_s"]),
                    p50_ms=summarize(m["p50"]),
                    p95_ms=summarize(m["p95"]),
                    p99_ms=summarize(m["p99"]),
                    conflicts=summarize(m["conflicts"]),
                    writes_per_chg=summarize(m["writes_chg"]),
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


def build_key_labels(keys: list[str]) -> tuple[dict[str, str], str | None]:
    if len(keys) <= 3:
        return ({k: k for k in keys}, None)
    counts = Counter(k[0].upper() for k in keys)
    seen: Counter[str] = Counter()
    mapping: dict[str, str] = {}
    for k in keys:
        letter = k[0].upper()
        if counts[letter] == 1:
            mapping[k] = letter
        else:
            seen[letter] += 1
            mapping[k] = f"{letter}{seen[letter]}"
    legend = ", ".join(f"{mapping[k]}={k}" for k in keys)
    return mapping, legend


def format_matrix_cell(
    flat_config: dict[str, str], keys: list[str], key_labels: dict[str, str]
) -> str:
    if not flat_config or not keys:
        return "default"
    return ", ".join(f"{key_labels.get(k, k)}={flat_config.get(k, '?')}" for k in keys)


def format_common_config(rows: list[AggregatedRow], matrix_keys: list[str]) -> str | None:
    if not rows:
        return None
    excluded = set(matrix_keys)
    parts = []
    for key in CANONICAL_CONFIG_KEYS:
        if key in excluded:
            continue
        values = {r.flat_config.get(key) for r in rows if key in r.flat_config}
        if len(values) == 1:
            val = next(iter(values))
            if val not in ("-", "none", "false", "default"):
                parts.append(f"{key}={val}")
    return " ".join(parts) if parts else None


def fmt_num(value: float, decimals: int) -> str:
    return f"{value:,.{decimals}f}"


def fmt_var(value: float | None, decimals: int) -> str:
    if value is None:
        return "—"
    return f"{value:,.{decimals}f}"


def fmt_delta(current: float, baseline: float | None) -> str:
    if baseline is None or baseline == 0.0:
        return "n/a"
    pct = ((current - baseline) / baseline) * 100.0
    return f"{pct:+.1f}%"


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
    key_labels, legend = build_key_labels(matrix_keys)
    common = format_common_config(rows, matrix_keys)
    if common:
        lines.append(f"config: {common}")
    if legend:
        lines.append(f"vars: {legend}")

    base_map = {r.match_key: r for r in baseline_rows} if baseline_rows is not None else None
    if base_map is None:
        headers = [
            "matrix",
            "phase",
            "n",
            "chg/s",
            "p50 ms",
            "p95 ms",
            "p99 ms",
            "conflicts",
            "writes/chg",
        ]
        right_align = {2, 3, 4, 5, 6, 7, 8}
        table_rows = [
            [
                format_matrix_cell(r.flat_config, matrix_keys, key_labels),
                r.phase,
                str(r.trials),
                fmt_num(r.chg_per_sec.median, 1),
                fmt_num(r.p50_ms.median, 3),
                fmt_num(r.p95_ms.median, 3),
                fmt_num(r.p99_ms.median, 3),
                fmt_num(r.conflicts.median, 0),
                fmt_num(r.writes_per_chg.median, 2),
            ]
            for r in rows
        ]
    else:
        headers = [
            "matrix",
            "phase",
            "chg/s",
            "base",
            "Δ%",
            "p50 ms",
            "base",
            "Δ%",
            "p95 ms",
            "base",
            "Δ%",
            "conflicts",
            "Δ%",
            "writes/chg",
        ]
        right_align = set(range(2, len(headers)))
        table_rows = []
        for r in rows:
            b = base_map.get(r.match_key)
            table_rows.append(
                [
                    format_matrix_cell(r.flat_config, matrix_keys, key_labels),
                    r.phase,
                    fmt_num(r.chg_per_sec.median, 1),
                    fmt_num(b.chg_per_sec.median, 1) if b else "n/a",
                    fmt_delta(r.chg_per_sec.median, b.chg_per_sec.median if b else None),
                    fmt_num(r.p50_ms.median, 3),
                    fmt_num(b.p50_ms.median, 3) if b else "n/a",
                    fmt_delta(r.p50_ms.median, b.p50_ms.median if b else None),
                    fmt_num(r.p95_ms.median, 3),
                    fmt_num(b.p95_ms.median, 3) if b else "n/a",
                    fmt_delta(r.p95_ms.median, b.p95_ms.median if b else None),
                    fmt_num(r.conflicts.median, 0),
                    fmt_delta(r.conflicts.median, b.conflicts.median if b else None),
                    fmt_num(r.writes_per_chg.median, 2),
                ]
            )

    widths = [len(h) for h in headers]
    for row in table_rows:
        for idx, cell in enumerate(row):
            widths[idx] = max(widths[idx], len(cell))

    def format_row(cells: list[str]) -> str:
        parts = []
        for idx, cell in enumerate(cells):
            if idx in right_align:
                parts.append(cell.rjust(widths[idx]))
            else:
                parts.append(cell.ljust(widths[idx]))
        return " | ".join(parts)

    separator = "-+-".join("-" * w for w in widths)
    has_multi_row_run = any(count > 1 for count in Counter(r.run_index for r in rows).values())
    lines.append(format_row(headers))
    lines.append(separator)
    for idx, row in enumerate(table_rows):
        if has_multi_row_run and idx > 0 and rows[idx].run_index != rows[idx - 1].run_index:
            lines.append(separator)
        lines.append(format_row(row))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    args, passthrough = parse_args(sys.argv[1:] if argv is None else argv)
    workloads = resolve_workloads(args.workloads, args.compare_only)

    if args.save is not None:
        args.save.mkdir(parents=True, exist_ok=True)

    binary = None if args.compare_only is not None else build_ingestion(args.debug)

    outputs: list[str] = []
    total = len(workloads)
    for idx, (name, path) in enumerate(workloads, start=1):
        print(
            f"[run_ingestion] workload ({idx}/{total}): {name} ({path})",
            file=sys.stderr,
            flush=True,
        )
        if args.compare_only is not None:
            raw = path.read_text(encoding="utf-8")
        else:
            assert binary is not None
            raw = run_ingestion(binary, path, passthrough)
            if args.save is not None:
                (args.save / f"{name}.json").write_text(raw, encoding="utf-8")

        data = json.loads(raw)
        rows = extract_rows(data)

        baseline_rows: list[AggregatedRow] | None = None
        if args.baseline is not None:
            base_path = args.baseline / f"{name}.json"
            if base_path.is_file():
                baseline_rows = extract_rows(json.loads(base_path.read_text(encoding="utf-8")))
            else:
                baseline_rows = []

        outputs.append(render_table(name, rows, baseline_rows))

    print("\n\n".join(outputs))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
