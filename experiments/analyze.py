"""Descriptive analysis of experiment runs.

Successful runs contribute to means. Failed and anomalous runs stay in the
report and are listed separately. They are not dropped from the log.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path

from experiments.design import baseline_configuration, configuration_by_id, load_design
from experiments.metrics import (
    cost_per_gb,
    describe,
    parallel_efficiency,
    percentage_difference,
    speedup,
)


def load_runs(path: Path) -> list[dict]:
    runs = []
    with path.open(encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            text = line.strip()
            if not text:
                continue
            try:
                runs.append(json.loads(text))
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{line_number} is not a JSON object") from exc
    return runs


def summarise(runs: list[dict], design: dict | None = None) -> dict:
    design = design or load_design()
    baseline_id = baseline_configuration(design)["id"]
    failed = [run for run in runs if not counts_toward_means(run)]
    grouped: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for run in runs:
        if counts_toward_means(run):
            grouped[(run["dataset_size_id"], run["configuration_id"])].append(run)

    cells = []
    baseline_mean_time: dict[str, float] = {}
    for dataset in design["dataset_sizes"]:
        key = (dataset["id"], baseline_id)
        stats = describe(_numbers(grouped.get(key, []), "job_seconds"))
        if stats is not None:
            baseline_mean_time[dataset["id"]] = stats["mean"]

    for dataset in design["dataset_sizes"]:
        for configuration in design["configurations"]:
            sample = grouped.get((dataset["id"], configuration["id"]), [])
            time_stats = describe(_numbers(sample, "job_seconds"))
            throughput_stats = describe(_numbers(sample, "throughput_mb_per_s"))
            cost_stats = describe(_numbers(sample, "cost_gbp_estimate"))
            cpu_stats = describe(_utilisation(sample, "cpu_utilisation"))
            slot_stats = describe(_utilisation(sample, "task_slot_occupancy"))
            heap_stats = describe(_utilisation(sample, "peak_heap_fraction"))
            spill_stats = describe(_utilisation(sample, "disk_spill_bytes"))
            input_bytes = _first_number(sample, "input_bytes")
            mean_time = None if time_stats is None else time_stats["mean"]
            mean_cost = None if cost_stats is None else cost_stats["mean"]
            gain = speedup(baseline_mean_time.get(dataset["id"]), mean_time)
            cells.append(
                {
                    "dataset_size_id": dataset["id"],
                    "configuration_id": configuration["id"],
                    "configuration_label": configuration["label"],
                    "p": configuration["p"],
                    "successful_runs": 0 if time_stats is None else time_stats["n"],
                    "input_bytes": input_bytes,
                    "job_seconds": time_stats,
                    "throughput_mb_per_s": throughput_stats,
                    "cost_gbp_estimate": cost_stats,
                    "cpu_utilisation": cpu_stats,
                    "task_slot_occupancy": slot_stats,
                    "peak_heap_fraction": heap_stats,
                    "disk_spill_bytes": spill_stats,
                    "cost_per_gb_gbp": None if mean_cost is None else cost_per_gb(mean_cost, input_bytes),
                    "speedup_vs_baseline": None if configuration["id"] == baseline_id else gain,
                    "parallel_efficiency": None
                    if configuration["id"] == baseline_id
                    else parallel_efficiency(gain, configuration["p"]),
                    "time_change_vs_baseline_pct": None
                    if configuration["id"] == baseline_id
                    else percentage_difference(mean_time, baseline_mean_time.get(dataset["id"])),
                    "cost_source": "estimate",
                }
            )

    return {
        "baseline_configuration_id": baseline_id,
        "cost_source": "estimate",
        "cells": cells,
        "excluded_from_means": [
            {
                "run_id": run.get("run_id"),
                "status": run.get("status"),
                "error": exclusion_reason(run),
            }
            for run in failed
        ],
    }


def counts_toward_means(run: dict) -> bool:
    """Only successful runs on a cluster that matched its configuration count."""
    return run.get("status") == "success" and run.get("cluster_validated") is True


def exclusion_reason(run: dict) -> str | None:
    if run.get("status") == "success" and run.get("cluster_validated") is not True:
        return "cluster not validated against the configuration"
    if run.get("status") == "dry_run":
        mismatches = run.get("cluster_mismatches") or []
        return "dry run: " + ("; ".join(mismatches) or "cluster not validated")
    return run.get("error")


def _numbers(runs: list[dict], field: str) -> list[float]:
    values = []
    for run in runs:
        value = run.get(field)
        if isinstance(value, (int, float)):
            values.append(float(value))
    return values


def _utilisation(runs: list[dict], field: str) -> list[float]:
    return _numbers([run.get("resource_utilisation") or {} for run in runs], field)


def _first_number(runs: list[dict], field: str) -> float | None:
    for run in runs:
        value = run.get(field)
        if isinstance(value, (int, float)):
            return float(value)
    return None


def render_table(summary: dict) -> str:
    header = (
        "size config    n  mean_s   sd_s  throughput  cost_gbp  cost_per_gb  speedup  efficiency"
        "  cpu_util  peak_heap"
    )
    lines = [header]
    for cell in summary["cells"]:
        time_stats = cell["job_seconds"] or {}
        throughput = cell["throughput_mb_per_s"] or {}
        cost = cell["cost_gbp_estimate"] or {}
        lines.append(
            " ".join(
                [
                    f"{cell['dataset_size_id']:<4}",
                    f"{cell['configuration_id']:<8}",
                    f"{cell['successful_runs']:>2}",
                    _fmt(time_stats.get("mean"), 8),
                    _fmt(time_stats.get("stdev"), 6),
                    _fmt(throughput.get("mean"), 11),
                    _fmt(cost.get("mean"), 9),
                    _fmt(cell["cost_per_gb_gbp"], 12),
                    _fmt(cell["speedup_vs_baseline"], 8),
                    _fmt(cell["parallel_efficiency"], 10),
                    _fmt((cell["cpu_utilisation"] or {}).get("mean"), 9),
                    _fmt((cell["peak_heap_fraction"] or {}).get("mean"), 10),
                ]
            )
        )
    if summary["excluded_from_means"]:
        lines.append("")
        lines.append("Runs kept out of the means (still reported):")
        for run in summary["excluded_from_means"]:
            lines.append(f"- {run['run_id']}: {run['status']}: {run['error']}")
    return "\n".join(lines)


def _fmt(value, width: int) -> str:
    if value is None:
        return f"{'-':>{width}}"
    return f"{value:>{width}.3f}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarise Chapter 3 experiment runs.")
    parser.add_argument("runs", type=Path, help="JSONL file produced by run_trial.py")
    parser.add_argument("--out", type=Path, help="Where to write summary.json")
    parser.add_argument(
        "--charts-dir",
        type=Path,
        help="Where to write the Chapter 5 figures and results_table.csv (default: charts/ beside the runs file)",
    )
    parser.add_argument("--no-charts", action="store_true", help="Skip the figures")
    args = parser.parse_args()
    design = load_design()
    configuration_by_id(design, baseline_configuration(design)["id"])
    summary = summarise(load_runs(args.runs), design)
    text = render_table(summary)
    print(text)
    destination = args.out or args.runs.with_name("summary.json")
    destination.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"\nWrote {destination}")
    if args.no_charts:
        return
    if not any(cell["successful_runs"] for cell in summary["cells"]):
        print("No runs count toward the means yet, so no charts were drawn.")
        return
    try:
        from experiments.charts import render_charts
    except ImportError as exc:
        print(f"Charts skipped: {exc}. Install matplotlib to draw them.")
        return
    charts_dir = args.charts_dir or args.runs.with_name("charts")
    for path in render_charts(summary, charts_dir):
        print(f"Wrote {path}")


if __name__ == "__main__":
    main()
