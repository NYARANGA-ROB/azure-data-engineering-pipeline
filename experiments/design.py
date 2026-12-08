"""Load the experimental design and the fixed run order."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Mapping

PACKAGE_DIR = Path(__file__).resolve().parent
DESIGN_PATH = PACKAGE_DIR / "design.json"


def load_design(path: Path | None = None) -> dict:
    design_path = path or DESIGN_PATH
    with design_path.open(encoding="utf-8") as handle:
        return json.load(handle)


def configuration_by_id(design: Mapping, configuration_id: str) -> dict:
    for item in design["configurations"]:
        if item["id"] == configuration_id:
            return item
    known = ", ".join(item["id"] for item in design["configurations"])
    raise KeyError(f"Unknown configuration {configuration_id}. Known ids: {known}")


def dataset_by_id(design: Mapping, dataset_size_id: str) -> dict:
    for item in design["dataset_sizes"]:
        if item["id"] == dataset_size_id:
            return item
    known = ", ".join(item["id"] for item in design["dataset_sizes"])
    raise KeyError(f"Unknown dataset size {dataset_size_id}. Known ids: {known}")


def baseline_configuration(design: Mapping) -> dict:
    baselines = [item for item in design["configurations"] if item.get("role") == "baseline"]
    if len(baselines) != 1:
        raise ValueError("The design must name exactly one baseline configuration.")
    return baselines[0]
