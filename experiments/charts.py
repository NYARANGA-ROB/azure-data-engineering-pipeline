"""Chapter 5 figures and table, drawn from the analysis summary.

Every figure has one y-axis and uses the same identity for each configuration
across all charts (colour, marker and line style together, so print and
colour-blind readers can still tell them apart). Error bars are one standard
deviation and are drawn only where a cell has at least two successful runs.

  fig1_time_vs_size.png        E1 / SQ1: mean job seconds against input size
  fig2_throughput_vs_size.png  SQ1: throughput against input size
  fig3_speedup.png             E2 / SQ2: speed-up over C1 at each dataset size
  fig4_efficiency.png          SQ2: parallel efficiency (speed-up / p)
  fig5_cpu_utilisation.png     SQ2: CPU utilisation of the allocated cores
  fig6_cost_vs_time.png        SQ3: estimated cost per run against job seconds
  results_table.csv            every cell's numbers (the table view)
"""

from __future__ import annotations

import csv
from pathlib import Path

# Validated categorical slots 1-3 (all-pairs CVD and normal-vision checks pass).
SERIES = {
    "C1": {"color": "#257de0", "marker": "o", "linestyle": "-"},
    "C2": {"color": "#f47230", "marker": "s", "linestyle": "--"},
    "C3": {"color": "#00b894", "marker": "^", "linestyle": ":"},
}
SIZE_MARKERS = {"S": "o", "M": "s", "L": "^"}
TEXT = "#191919"
TEXT_SECONDARY = "#666666"
GRID = "#e6e6e6"
SURFACE = "#ffffff"
REFERENCE = "#9c9c9c"
BYTES_PER_GB = 1024 ** 3


def _pyplot():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update(
        {
            "figure.facecolor": SURFACE,
            "axes.facecolor": SURFACE,
            "axes.edgecolor": GRID,
            "axes.labelcolor": TEXT_SECONDARY,
            "axes.titlecolor": TEXT,
            "axes.titlesize": 12,
            "axes.titleweight": "bold",
            "axes.titlelocation": "left",
            "axes.labelsize": 10,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "axes.axisbelow": True,
            "grid.color": GRID,
            "grid.linewidth": 0.8,
            "xtick.color": TEXT_SECONDARY,
            "ytick.color": TEXT_SECONDARY,
            "font.size": 10,
            "legend.frameon": False,
            "legend.labelcolor": TEXT,
            "savefig.dpi": 200,
            "savefig.bbox": "tight",
        }
    )
    return plt


def _note(ax, text, below_points):
    """Footnote anchored under the axis label, so it can never overlap it."""
    ax.annotate(
        text, xy=(0, 0), xycoords="axes fraction", xytext=(0, -below_points),
        textcoords="offset points", ha="left", va="top", color=TEXT_SECONDARY, fontsize=8,
        annotation_clip=False,
    )


def _mean(stats):
    return None if not stats else stats.get("mean")


def _sd(stats):
    if not stats or (stats.get("n") or 0) < 2:
        return None
    return stats.get("stdev")


def _cells(summary: dict) -> list[dict]:
    return summary.get("cells", [])


def _cell(summary: dict, size: str, config: str) -> dict | None:
    for cell in _cells(summary):
        if cell["dataset_size_id"] == size and cell["configuration_id"] == config:
            return cell
    return None


def _order(summary: dict):
    sizes = list(dict.fromkeys(cell["dataset_size_id"] for cell in _cells(summary)))
    configs = list(dict.fromkeys(cell["configuration_id"] for cell in _cells(summary)))
    return sizes, configs


def _style(config: str) -> dict:
    return SERIES.get(config, {"color": TEXT_SECONDARY, "marker": "D", "linestyle": "-"})


def _label(config: str, cell: dict | None) -> str:
    if cell and cell.get("p"):
        return f"{config} (p = {cell['p']})"
    return config


def _line_by_size(plt, summary, field, ylabel, title, path, note=None):
    sizes, configs = _order(summary)
    fig, ax = plt.subplots(figsize=(7, 4.2))
    tick_x, tick_labels = {}, {}
    drawn = False
    for config in configs:
        xs, ys, errs = [], [], []
        for size in sizes:
            cell = _cell(summary, size, config)
            value = _mean(cell[field]) if cell else None
            gb = None if not cell or not cell.get("input_bytes") else cell["input_bytes"] / BYTES_PER_GB
            if value is None or gb is None:
                continue
            xs.append(gb)
            ys.append(value)
            errs.append(_sd(cell[field]) or 0)
            tick_x[size] = gb
        if not xs:
            continue
        drawn = True
        style = _style(config)
        any_cell = next((_cell(summary, s, config) for s in sizes if _cell(summary, s, config)), None)
        ax.errorbar(
            xs, ys, yerr=errs, color=style["color"], marker=style["marker"], linestyle=style["linestyle"],
            linewidth=2, markersize=8, markeredgecolor=SURFACE, markeredgewidth=1.5, capsize=3,
            elinewidth=1, label=_label(config, any_cell),
        )
        ax.annotate(
            config, (xs[-1], ys[-1]), xytext=(8, 0), textcoords="offset points",
            va="center", color=TEXT, fontsize=9,
        )
    if not drawn:
        plt.close(fig)
        return None
    for size, gb in tick_x.items():
        tick_labels[gb] = f"{size}\n{gb:.2f} GB"
    ax.set_xticks(list(tick_labels))
    ax.set_xticklabels(list(tick_labels.values()))
    ax.set_xlabel("Dataset size (input Parquet)")
    ax.set_ylabel(ylabel)
    ax.set_ylim(bottom=0)
    ax.set_title(title)
    ax.legend(loc="upper left")
    if note:
        _note(ax, note, 62)
    fig.savefig(path)
    plt.close(fig)
    return path


def _grouped_bars(plt, summary, value_of, configs, ylabel, title, path, reference=None, note=None, percent=False):
    sizes, _ = _order(summary)
    width = 0.8 / max(len(configs), 1)
    fig, ax = plt.subplots(figsize=(7, 4.2))
    drawn = False
    for index, config in enumerate(configs):
        xs, ys = [], []
        for position, size in enumerate(sizes):
            cell = _cell(summary, size, config)
            value = value_of(cell) if cell else None
            if value is None:
                continue
            xs.append(position + (index - (len(configs) - 1) / 2) * width)
            ys.append(value * 100 if percent else value)
        if not xs:
            continue
        drawn = True
        style = _style(config)
        any_cell = next((_cell(summary, s, config) for s in sizes if _cell(summary, s, config)), None)
        bars = ax.bar(
            xs, ys, width=width, color=style["color"], edgecolor=SURFACE, linewidth=2,
            label=_label(config, any_cell),
        )
        for bar, value in zip(bars, ys):
            text = f"{value:.0f}%" if percent else f"{value:.2f}"
            ax.annotate(
                text, (bar.get_x() + bar.get_width() / 2, bar.get_height()), xytext=(0, 3),
                textcoords="offset points", ha="center", va="bottom", color=TEXT, fontsize=8,
            )
    if not drawn:
        plt.close(fig)
        return None
    if reference is not None:
        value, text = reference
        ax.axhline(value, color=REFERENCE, linewidth=1.2, linestyle="--", zorder=1, label=text)
    ax.set_xticks(range(len(sizes)))
    ax.set_xticklabels(sizes)
    ax.set_xlabel("Dataset size")
    ax.set_ylabel(ylabel)
    ax.set_ylim(bottom=0)
    ax.grid(axis="x", visible=False)
    ax.set_title(title, pad=30)
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(handles, labels, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=len(labels), borderaxespad=0.2)
    ax.margins(y=0.12)
    if note:
        _note(ax, note, 40)
    fig.savefig(path)
    plt.close(fig)
    return path


def _cost_vs_time(plt, summary, path):
    sizes, configs = _order(summary)
    fig, ax = plt.subplots(figsize=(7, 4.6))
    drawn = False
    for config in configs:
        style = _style(config)
        first = True
        for size in sizes:
            cell = _cell(summary, size, config)
            if not cell:
                continue
            time, cost = _mean(cell["job_seconds"]), _mean(cell["cost_gbp_estimate"])
            if time is None or cost is None:
                continue
            drawn = True
            ax.scatter(
                time, cost, s=70, color=style["color"], marker=SIZE_MARKERS.get(size, "D"),
                edgecolors=SURFACE, linewidths=1.5, zorder=3, label=_label(config, cell) if first else None,
            )
            first = False
            ax.annotate(
                f"{size}·{config}", (time, cost), xytext=(7, 4), textcoords="offset points",
                color=TEXT, fontsize=8,
            )
    if not drawn:
        plt.close(fig)
        return None
    ax.set_xlabel("Mean job seconds (lower is faster)")
    ax.set_ylabel("Mean estimated cost per run (£)")
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.set_title("Cost against execution time")
    ax.legend(loc="upper left")
    _note(
        ax,
        "Marker shape = dataset size (circle S, square M, triangle L). Costs are estimates from list prices, "
        "not invoiced charges.\nPoints nearer the origin are both faster and cheaper.",
        40,
    )
    fig.savefig(path)
    plt.close(fig)
    return path


TABLE_COLUMNS = [
    ("dataset_size_id", lambda c: c["dataset_size_id"]),
    ("configuration_id", lambda c: c["configuration_id"]),
    ("p", lambda c: c["p"]),
    ("successful_runs", lambda c: c["successful_runs"]),
    ("input_gb", lambda c: None if not c.get("input_bytes") else c["input_bytes"] / BYTES_PER_GB),
    ("job_seconds_mean", lambda c: _mean(c["job_seconds"])),
    ("job_seconds_sd", lambda c: (c["job_seconds"] or {}).get("stdev")),
    ("job_seconds_min", lambda c: (c["job_seconds"] or {}).get("min")),
    ("job_seconds_max", lambda c: (c["job_seconds"] or {}).get("max")),
    ("throughput_mb_per_s", lambda c: _mean(c["throughput_mb_per_s"])),
    ("cost_gbp_estimate", lambda c: _mean(c["cost_gbp_estimate"])),
    ("cost_per_gb_gbp", lambda c: c["cost_per_gb_gbp"]),
    ("speedup_vs_baseline", lambda c: c["speedup_vs_baseline"]),
    ("parallel_efficiency", lambda c: c["parallel_efficiency"]),
    ("time_change_vs_baseline_pct", lambda c: c["time_change_vs_baseline_pct"]),
    ("cpu_utilisation", lambda c: _mean(c.get("cpu_utilisation"))),
    ("task_slot_occupancy", lambda c: _mean(c.get("task_slot_occupancy"))),
    ("peak_heap_fraction", lambda c: _mean(c.get("peak_heap_fraction"))),
    ("disk_spill_bytes", lambda c: _mean(c.get("disk_spill_bytes"))),
]


def write_table(summary: dict, path: Path) -> Path:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow([name for name, _ in TABLE_COLUMNS])
        for cell in _cells(summary):
            row = []
            for _, getter in TABLE_COLUMNS:
                value = getter(cell)
                row.append("" if value is None else (f"{value:.6g}" if isinstance(value, float) else value))
            writer.writerow(row)
    return path


def render_charts(summary: dict, out_dir: Path) -> list[Path]:
    """Write every figure that has data, plus the CSV table. Returns the paths written."""
    plt = _pyplot()
    out_dir.mkdir(parents=True, exist_ok=True)
    _, configs = _order(summary)
    baseline = summary.get("baseline_configuration_id")
    distributed = [config for config in configs if config != baseline]
    error_note = "Error bars: one standard deviation across replicates (shown where n ≥ 2)."
    written = [
        _line_by_size(
            plt, summary, "job_seconds", "Mean job seconds", "Execution time by dataset size",
            out_dir / "fig1_time_vs_size.png", note=error_note,
        ),
        _line_by_size(
            plt, summary, "throughput_mb_per_s", "Throughput (MB/s)", "Throughput by dataset size",
            out_dir / "fig2_throughput_vs_size.png", note=error_note,
        ),
        _grouped_bars(
            plt, summary, lambda c: c["speedup_vs_baseline"], distributed, f"Speed-up over {baseline}",
            f"Speed-up over the single-node baseline ({baseline})", out_dir / "fig3_speedup.png",
            reference=(1.0, f"no gain ({baseline})"),
            note="Speed-up = mean job seconds of the baseline / mean job seconds of the configuration, same dataset size.",
        ),
        _grouped_bars(
            plt, summary, lambda c: c["parallel_efficiency"], distributed, "Parallel efficiency (speed-up / p)",
            "Parallel efficiency", out_dir / "fig4_efficiency.png",
            note="Efficiency = speed-up / p, with p the worker cores of the configuration (Chapter 3 definition).",
        ),
        _grouped_bars(
            plt, summary, lambda c: _mean(c.get("cpu_utilisation")), configs, "CPU utilisation (%)",
            "CPU utilisation of the allocated cores", out_dir / "fig5_cpu_utilisation.png", percent=True,
            note="CPU utilisation = executor CPU seconds / (job seconds × p).",
        ),
        _cost_vs_time(plt, summary, out_dir / "fig6_cost_vs_time.png"),
        write_table(summary, out_dir / "results_table.csv"),
    ]
    return [path for path in written if path is not None]
