"""Compare the schema of every monthly source file before they are combined.

TLC files can change between months: a column's type changes (for example
passenger_count stored as an integer one month and a double the next), a new
column appears, or a name changes case (Airport_fee / airport_fee). Spark
reads a folder of Parquet files using one file's schema, so such drift can
fail the read or silently turn values into nulls.

Errors (stop subset preparation unless explicitly allowed):
  - a required column is missing from a file
  - the same column has different types in different files
Warnings (recorded in the manifest):
  - a column appears in some files only
  - a column's name differs only by letter case between files
"""

from __future__ import annotations

from typing import Iterable, Mapping


def compare_schemas(schemas: Mapping[str, Mapping[str, str]], required: Iterable[str]) -> dict:
    """schemas maps file name -> {column name: type string}."""
    files = sorted(schemas)
    required_keys = {name.lower(): name for name in required}
    errors: list[str] = []
    warnings: list[str] = []

    # Group by lower-case name, because Spark resolves columns case-insensitively.
    seen: dict[str, dict[str, tuple[str, str]]] = {}
    for file_name in files:
        for column, data_type in schemas[file_name].items():
            seen.setdefault(column.lower(), {})[file_name] = (column, data_type)

    for key in sorted(seen):
        by_file = seen[key]
        spellings = sorted({column for column, _ in by_file.values()})
        if len(spellings) > 1:
            warnings.append(f"column name differs by case: {', '.join(spellings)}")
        types: dict[str, list[str]] = {}
        for file_name, (_, data_type) in by_file.items():
            types.setdefault(data_type, []).append(file_name)
        if len(types) > 1:
            detail = "; ".join(
                f"{data_type} in {', '.join(sorted(names))}" for data_type, names in sorted(types.items())
            )
            errors.append(f"column {spellings[0]} has different types: {detail}")
        missing = [name for name in files if name not in by_file]
        if missing:
            message = f"column {spellings[0]} missing from {', '.join(missing)}"
            (errors if key in required_keys else warnings).append(message)

    for key, name in sorted(required_keys.items()):
        if key not in seen:
            errors.append(f"required column {name} missing from every file")

    return {
        "files_checked": len(files),
        "files": files,
        "column_counts": [{"file": name, "columns": len(schemas[name])} for name in files],
        "errors": errors,
        "warnings": warnings,
        "consistent": not errors,
    }


def read_file_schemas(spark, file_paths: Iterable[str]) -> dict[str, dict[str, str]]:
    """Read each file's own Parquet schema (footer only, no data scan)."""
    schemas = {}
    for path in file_paths:
        schema = spark.read.parquet(path).schema
        schemas[path.rstrip("/").rsplit("/", 1)[-1]] = {
            field.name: field.dataType.simpleString() for field in schema.fields
        }
    return schemas
