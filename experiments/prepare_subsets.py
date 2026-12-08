"""Write the three deterministic dataset sizes as Parquet.

Small is a prefix of medium, and both are prefixes of the full ordered trip
set. Preparation is not part of the timed workload. Record counts and byte
sizes are stored in manifest.json beside each subset.

Before anything is combined, each monthly source file's schema is checked
(experiments/schema_check.py). Missing required columns or a column whose
type differs between months stop preparation, unless --allow-schema-drift is
given. The check is written to schema_check.json under the destination root
and copied into every manifest.
"""

from __future__ import annotations

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from experiments.design import load_design
from experiments.schema_check import compare_schemas, read_file_schemas
from experiments.storage import list_files, path_size_bytes, write_text
from experiments.workload import REQUIRED_COLUMNS


def canonical_order(frame, columns: list[str]):
    present = [name for name in columns if name in frame.columns]
    missing = [name for name in columns if name not in frame.columns]
    if missing:
        raise ValueError(f"Cannot build a deterministic subset. Missing columns: {', '.join(missing)}")
    return frame.orderBy(*[F.col(name).asc_nulls_last() for name in present])


def check_source_schemas(spark: SparkSession, source: str, design: dict) -> dict:
    files = list_files(spark, source)
    if not files:
        raise ValueError(f"No Parquet files found under {source}")
    required = list(dict.fromkeys([*design["canonical_order"], *REQUIRED_COLUMNS]))
    report = compare_schemas(read_file_schemas(spark, files), required)
    for message in report["warnings"]:
        print(f"schema warning: {message}")
    for message in report["errors"]:
        print(f"schema ERROR: {message}")
    print(f"Checked {report['files_checked']} source files: "
          f"{len(report['errors'])} errors, {len(report['warnings'])} warnings")
    return report


def materialise_subsets(
    spark: SparkSession,
    source: str,
    destination_root: str,
    design: dict,
    allow_schema_drift: bool = False,
) -> list[dict]:
    schema_report = check_source_schemas(spark, source, design)
    write_text(
        spark,
        f"{destination_root.rstrip('/')}/schema_check.json",
        json.dumps(schema_report, indent=2) + "\n",
    )
    if schema_report["errors"] and not allow_schema_drift:
        raise ValueError(
            "Monthly source files disagree on their schema; see schema_check.json. "
            "Fix or cast the files, or pass --allow-schema-drift to record and continue."
        )
    source_frame = spark.read.parquet(source)
    available = source_frame.count()
    ordered = canonical_order(source_frame, design["canonical_order"])
    manifests = []

    for dataset in design["dataset_sizes"]:
        requested = dataset["max_rows"]
        if requested is not None and available < requested:
            raise ValueError(
                f"Dataset {dataset['id']} needs {requested} rows but the source has {available}."
            )
        subset = ordered if requested is None else ordered.limit(int(requested))
        trips_path = f"{destination_root.rstrip('/')}/{dataset['id']}/trips"
        subset.write.mode("overwrite").parquet(trips_path)
        row_count = spark.read.parquet(trips_path).count()
        if requested is not None and row_count != requested:
            raise ValueError(
                f"Dataset {dataset['id']} wrote {row_count} rows, expected {requested}."
            )
        manifest = {
            "dataset_size_id": dataset["id"],
            "label": dataset["label"],
            "requested_rows": requested,
            "input_rows": row_count,
            "input_bytes": path_size_bytes(spark, trips_path),
            "source": source,
            "trips_path": trips_path,
            "order": design["canonical_order"],
            "source_schema_check": schema_report,
        }
        manifest_path = f"{destination_root.rstrip('/')}/{dataset['id']}/manifest.json"
        write_text(spark, manifest_path, json.dumps(manifest, indent=2) + "\n")
        manifests.append(manifest)
        print(
            f"{dataset['id']}: {row_count} rows, {manifest['input_bytes']} bytes -> {trips_path}"
        )
    return manifests


def main() -> None:
    design = load_design()
    parser = argparse.ArgumentParser(description="Prepare the three deterministic Parquet subsets.")
    parser.add_argument("--source", default=design["constants"]["raw_trips_path"])
    parser.add_argument("--destination", default=design["constants"]["subset_root"])
    parser.add_argument(
        "--allow-schema-drift",
        action="store_true",
        help="Continue when months disagree on schema. The differences are still recorded.",
    )
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    materialise_subsets(spark, args.source, args.destination, design, args.allow_schema_drift)


if __name__ == "__main__":
    main()
