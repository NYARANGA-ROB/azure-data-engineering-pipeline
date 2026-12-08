"""Run one trial of the fixed workload and append a result row.

Cluster startup, executor warmup and output deletion are timed separately
from job_seconds. A failed trial is written to the results log and then
re-raised, so the failure is both reported and visible to the job runner.

Before the timed section the live cluster is compared with the requested
configuration: it must be a Databricks cluster of the right node type with
the right number of executors. A run on any other Spark (for example local
Spark on a laptop) is refused, unless allow_unvalidated_cluster is set, in
which case it is logged with status "dry_run" and kept out of the means.
"""

from __future__ import annotations

import argparse
import json
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path

from experiments.design import configuration_by_id, load_design
from experiments.metrics import cost_per_run, hourly_price_per_node, node_count, throughput_mb_per_s, to_gbp
from experiments.storage import delete_path, path_size_bytes, read_manifest
from experiments.utilisation import collect_utilisation
from experiments.workload import aggregate, clean_and_transform, write_aggregates


def execute_trial(
    spark,
    *,
    dataset_size_id: str,
    configuration_id: str,
    replicate: int,
    subset_path: str,
    output_root: str,
    results_path: str,
    cache_mode: str = "cold",
    cluster_startup_seconds: float | None = None,
    design_path: str | None = None,
    allow_unvalidated_cluster: bool = False,
    executor_wait_seconds: float = 300.0,
) -> dict:
    started = datetime.now(timezone.utc)
    design = load_design(Path(design_path) if design_path else None)
    configuration = configuration_by_id(design, configuration_id)
    pricing = design["pricing"]
    run_id = f"{dataset_size_id}_{configuration_id}_R{replicate}"
    output_path = f"{output_root.rstrip('/')}/{run_id}"
    trips_path = f"{subset_path.rstrip('/')}/trips"

    warmup_started = time.perf_counter()
    spark.range(1).count()
    warmup_seconds = time.perf_counter() - warmup_started

    manifest = {}
    try:
        manifest = read_manifest(spark, subset_path)
    except Exception:
        manifest = {}
    input_bytes = manifest.get("input_bytes")
    if input_bytes is None:
        input_bytes = path_size_bytes(spark, trips_path)
    input_rows = manifest.get("input_rows")

    record = {
        "run_id": run_id,
        "dataset_size_id": dataset_size_id,
        "configuration_id": configuration_id,
        "replicate": int(replicate),
        "cache_mode": cache_mode,
        "status": "success",
        "started_at": started.isoformat(),
        "input_rows": input_rows,
        "input_bytes": input_bytes,
        "cluster_startup_seconds": cluster_startup_seconds,
        "warmup_seconds": warmup_seconds,
        "job_seconds": None,
        "throughput_mb_per_s": None,
        "cost_gbp_estimate": None,
        "currency": "GBP",
        "cost_source": "estimate",
        "p": configuration["p"],
        "worker_count": configuration["workers"],
        "node_count": node_count(configuration),
        "allocated_cores": configuration["p"],
        "allocated_memory_gb": configuration["node_memory_gb"] * node_count(configuration),
        "executor_memory": configuration["executor_memory"],
        "spark_version": spark.version,
        "region": design["constants"]["cloud_region"],
        "output_path": output_path,
        "cluster_validated": False,
        "cluster_mismatches": None,
        "observed_cluster": None,
        "disk_cache_enabled": None,
        "resource_utilisation": None,
        "executor_memory_status": None,
        "error": None,
    }

    try:
        if cache_mode not in {"cold", "warm"}:
            raise ValueError("cache_mode must be 'cold' or 'warm'. Official runs are cold.")
        observed = wait_for_cluster(spark, configuration, executor_wait_seconds)
        mismatches = cluster_mismatches(configuration, observed)
        record["observed_cluster"] = observed
        record["cluster_mismatches"] = mismatches
        record["cluster_validated"] = not mismatches
        if mismatches:
            if not allow_unvalidated_cluster:
                raise RuntimeError(
                    f"Live cluster does not match {configuration_id}: " + "; ".join(mismatches)
                )
            record["status"] = "dry_run"
        if cache_mode == "cold":
            _set_conf(spark, "spark.databricks.io.cache.enabled", "false")
        record["disk_cache_enabled"] = _get_conf(spark, "spark.databricks.io.cache.enabled")
        delete_path(spark, output_path)
        job_group = f"{run_id}-{uuid.uuid4().hex[:8]}"
        spark.sparkContext.setJobGroup(job_group, f"timed workload {run_id}")
        try:
            job_started = time.perf_counter()
            frame = spark.read.parquet(trips_path)
            cleaned = clean_and_transform(frame)
            if cache_mode == "warm":
                cleaned = cleaned.persist()
                cleaned.count()
            write_aggregates(aggregate(cleaned), output_path)
            record["job_seconds"] = time.perf_counter() - job_started
        finally:
            spark.sparkContext._jsc.clearJobGroup()
        record["resource_utilisation"] = collect_utilisation(
            spark,
            job_group,
            job_seconds=record["job_seconds"],
            p=configuration["p"],
            single_node=bool(configuration.get("single_node")),
        )
        record["throughput_mb_per_s"] = throughput_mb_per_s(input_bytes, record["job_seconds"])
        price_gbp = to_gbp(
            hourly_price_per_node(
                pricing["vm_hourly_usd"],
                pricing["dbu_per_node_hour"],
                pricing["dbu_price_usd"],
            ),
            pricing["gbp_per_usd"],
        )
        record["cost_gbp_estimate"] = cost_per_run(
            record["job_seconds"],
            price_gbp,
            node_count(configuration),
        )
        record["executor_memory_status"] = executor_memory_status(spark)
        if cache_mode == "warm":
            cleaned.unpersist()
    except Exception as exc:
        record["status"] = "failed"
        record["error"] = f"{type(exc).__name__}: {exc}"
        record["traceback"] = traceback.format_exc()
        _append_result(results_path, record)
        raise
    else:
        _append_result(results_path, record)
    return record


def _get_conf(spark, key: str) -> str | None:
    try:
        return spark.conf.get(key, None)
    except Exception:
        return None


def _set_conf(spark, key: str, value: str) -> None:
    try:
        spark.conf.set(key, value)
    except Exception:
        pass


def observe_cluster(spark) -> dict:
    """What the running Spark actually is, as opposed to what the design says."""
    status = executor_memory_status(spark)
    block_managers = None
    if isinstance(status, dict) and "unavailable" not in status:
        block_managers = len(status)
    return {
        "databricks_cluster_id": _get_conf(spark, "spark.databricks.clusterUsageTags.clusterId"),
        "node_type": _get_conf(spark, "spark.databricks.clusterUsageTags.clusterNodeType"),
        "driver_node_type": _get_conf(spark, "spark.databricks.clusterUsageTags.driverNodeType"),
        "spark_master": _get_conf(spark, "spark.master"),
        "block_managers": block_managers,
        "default_parallelism": spark.sparkContext.defaultParallelism,
    }


def expected_block_managers(configuration: dict) -> int:
    """The driver always registers a block manager; each worker adds one executor."""
    return 1 + int(configuration["workers"])


def cluster_mismatches(configuration: dict, observed: dict) -> list[str]:
    problems = []
    if not observed.get("databricks_cluster_id"):
        problems.append("not running on a Databricks cluster")
    node_type = observed.get("node_type")
    if node_type and node_type != configuration["node_type"]:
        problems.append(f"node type is {node_type}, expected {configuration['node_type']}")
    expected = expected_block_managers(configuration)
    found = observed.get("block_managers")
    if found != expected:
        problems.append(f"{found} block managers (driver + executors), expected {expected}")
    master = observed.get("spark_master") or ""
    if configuration.get("single_node") and not master.startswith("local"):
        problems.append(f"spark.master is {master!r}, expected local mode for single node")
    if not configuration.get("single_node") and master.startswith("local"):
        problems.append(f"spark.master is {master!r}, a distributed config cannot run in local mode")
    return problems


def wait_for_cluster(spark, configuration: dict, timeout_seconds: float) -> dict:
    """Give workers time to register, then return the observed cluster."""
    deadline = time.monotonic() + max(timeout_seconds, 0)
    expected = expected_block_managers(configuration)
    observed = observe_cluster(spark)
    while (observed["block_managers"] or 0) < expected and time.monotonic() < deadline:
        time.sleep(5)
        observed = observe_cluster(spark)
    return observed


def executor_memory_status(spark) -> dict | None:
    """Snapshot executor memory after the timed section. Missing metrics stay null."""
    try:
        statuses = spark._jsc.sc().getExecutorMemoryStatus()
        iterator = statuses.iterator()
        snapshot = {}
        while iterator.hasNext():
            entry = iterator.next()
            pair = entry._2()
            snapshot[str(entry._1())] = {
                "max_bytes": int(pair._1()),
                "remaining_bytes": int(pair._2()),
            }
        return snapshot
    except Exception as exc:
        return {"unavailable": str(exc)}


def _append_result(path: str, record: dict) -> None:
    if "://" in path:
        raise ValueError("Write results_path to a local or repo file so failed runs are retained.")
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one Chapter 3 trial.")
    parser.add_argument("--dataset-size", required=True, choices=["S", "M", "L"])
    parser.add_argument("--configuration", required=True, choices=["C1", "C2", "C3"])
    parser.add_argument("--replicate", required=True, type=int)
    parser.add_argument("--subset-path", required=True)
    parser.add_argument("--output-root", required=True)
    parser.add_argument("--results", required=True)
    parser.add_argument("--cache-mode", default="cold", choices=["cold", "warm"])
    parser.add_argument("--cluster-startup-seconds", type=float)
    parser.add_argument(
        "--allow-unvalidated-cluster",
        action="store_true",
        help="Run even if the live cluster does not match the configuration. Logged as dry_run.",
    )
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    record = execute_trial(
        spark,
        dataset_size_id=args.dataset_size,
        configuration_id=args.configuration,
        replicate=args.replicate,
        subset_path=args.subset_path,
        output_root=args.output_root,
        results_path=args.results,
        cache_mode=args.cache_mode,
        cluster_startup_seconds=args.cluster_startup_seconds,
        allow_unvalidated_cluster=args.allow_unvalidated_cluster,
        executor_wait_seconds=0 if args.allow_unvalidated_cluster else 300.0,
    )
    print(json.dumps(record, indent=2))


if __name__ == "__main__":
    main()
