"""Build the interleaved run order required by Chapter 3.

Each dataset size is crossed with each configuration. Replicates are spread so
that every size-configuration pair appears once before any pair is repeated.
The pair order is shuffled again for every replicate, from one generator seeded
with the design seed, so no pair is always first or always last.
"""

from __future__ import annotations

import csv
import json
import random
from pathlib import Path

from experiments.design import PACKAGE_DIR, load_design


def build_run_order(design: dict | None = None) -> list[dict]:
    design = design or load_design()
    cells = [
        (dataset["id"], configuration["id"])
        for dataset in design["dataset_sizes"]
        for configuration in design["configurations"]
    ]
    generator = random.Random(design["run_order_seed"])

    runs = []
    run_order = 1
    for replicate in range(1, int(design["replicates"]) + 1):
        order = list(cells)
        generator.shuffle(order)
        for dataset_size_id, configuration_id in order:
            runs.append(
                {
                    "run_order": run_order,
                    "run_id": f"{dataset_size_id}_{configuration_id}_R{replicate}",
                    "dataset_size_id": dataset_size_id,
                    "configuration_id": configuration_id,
                    "replicate": replicate,
                    "cache_mode": design["constants"]["cache_mode_for_official_runs"],
                }
            )
            run_order += 1
    return runs


def write_run_order(destination: Path | None = None, design: dict | None = None) -> Path:
    destination = destination or (PACKAGE_DIR / "run_order.json")
    runs = build_run_order(design)
    destination.write_text(json.dumps(runs, indent=2) + "\n", encoding="utf-8")
    csv_path = destination.with_suffix(".csv")
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(runs[0].keys()))
        writer.writeheader()
        writer.writerows(runs)
    return destination


def main() -> None:
    path = write_run_order()
    print(f"Wrote {path} and {path.with_suffix('.csv')}")


if __name__ == "__main__":
    main()
