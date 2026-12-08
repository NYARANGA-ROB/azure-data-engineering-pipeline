"""Checks for the Chapter 3 metric definitions and the run plan."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from experiments.analyze import render_table, summarise
from experiments.design import configuration_by_id, load_design
from experiments.metrics import (
    cost_per_gb,
    cost_per_run,
    describe,
    hourly_price_per_node,
    parallel_efficiency,
    speedup,
    throughput_mb_per_s,
    to_gbp,
)
from experiments.run_plan import build_run_order
from experiments.run_trial import cluster_mismatches
from experiments.schema_check import compare_schemas
from experiments.utilisation import parse_memory, summarise_utilisation


class MetricTests(unittest.TestCase):
    def test_throughput_uses_megabytes_over_job_seconds(self):
        self.assertAlmostEqual(throughput_mb_per_s(2 * 1024 * 1024, 4), 0.5)

    def test_cost_formula_matches_chapter_definition(self):
        pricing = load_design()["pricing"]
        price_gbp = to_gbp(
            hourly_price_per_node(pricing["vm_hourly_usd"], pricing["dbu_per_node_hour"], pricing["dbu_price_usd"]),
            pricing["gbp_per_usd"],
        )
        self.assertEqual(pricing["currency"], "GBP")
        self.assertAlmostEqual(price_gbp, 0.451 * pricing["gbp_per_usd"])
        self.assertAlmostEqual(cost_per_run(3600, price_gbp, 3), price_gbp * 3)

    def test_speedup_and_efficiency(self):
        self.assertAlmostEqual(speedup(12, 6), 2)
        self.assertAlmostEqual(parallel_efficiency(2, 8), 0.25)

    def test_cost_per_gb(self):
        self.assertAlmostEqual(cost_per_gb(2, 2 * (1024 ** 3)), 1)

    def test_describe_reports_mean_stdev_and_range(self):
        stats = describe([10, 12, 14])
        self.assertEqual(stats["n"], 3)
        self.assertAlmostEqual(stats["mean"], 12)
        self.assertAlmostEqual(stats["range"], 4)
        self.assertIsNotNone(stats["stdev"])


class RunPlanTests(unittest.TestCase):
    def test_plan_has_27_interleaved_runs(self):
        runs = build_run_order()
        self.assertEqual(len(runs), 27)
        self.assertEqual(len({run["run_id"] for run in runs}), 27)
        first_wave = runs[:9]
        pairs = {(run["dataset_size_id"], run["configuration_id"]) for run in first_wave}
        self.assertEqual(len(pairs), 9)
        self.assertTrue(all(run["replicate"] == 1 for run in first_wave))
        self.assertTrue(all(run["cache_mode"] == "cold" for run in runs))

    def test_each_replicate_has_its_own_order(self):
        runs = build_run_order()
        orders = [
            [(run["dataset_size_id"], run["configuration_id"]) for run in runs if run["replicate"] == r]
            for r in (1, 2, 3)
        ]
        self.assertTrue(all(len(set(order)) == 9 for order in orders))
        self.assertGreater(len({tuple(order) for order in orders}), 1)


class ClusterCheckTests(unittest.TestCase):
    def _observed(self, **overrides):
        observed = {
            "databricks_cluster_id": "0101-000000-abc",
            "node_type": "Standard_D4ds_v4",
            "spark_master": "spark://10.0.0.4:7077",
            "block_managers": 3,
        }
        observed.update(overrides)
        return observed

    def test_matching_distributed_cluster_passes(self):
        c2 = configuration_by_id(load_design(), "C2")
        self.assertEqual(cluster_mismatches(c2, self._observed()), [])

    def test_matching_single_node_passes(self):
        c1 = configuration_by_id(load_design(), "C1")
        observed = self._observed(spark_master="local[*, 4]", block_managers=1)
        self.assertEqual(cluster_mismatches(c1, observed), [])

    def test_local_laptop_spark_is_rejected_for_every_config(self):
        laptop = {
            "databricks_cluster_id": None,
            "node_type": None,
            "spark_master": "local[*]",
            "block_managers": 1,
        }
        design = load_design()
        for configuration_id in ("C1", "C2", "C3"):
            problems = cluster_mismatches(configuration_by_id(design, configuration_id), laptop)
            self.assertIn("not running on a Databricks cluster", problems)

    def test_wrong_worker_count_is_rejected(self):
        c3 = configuration_by_id(load_design(), "C3")
        problems = cluster_mismatches(c3, self._observed(block_managers=3))
        self.assertTrue(any("expected 5" in problem for problem in problems))


class SchemaCheckTests(unittest.TestCase):
    REQUIRED = ["tpep_pickup_datetime", "passenger_count"]

    def test_identical_months_are_consistent(self):
        month = {"tpep_pickup_datetime": "timestamp_ntz", "passenger_count": "bigint"}
        report = compare_schemas({"a.parquet": month, "b.parquet": dict(month)}, self.REQUIRED)
        self.assertTrue(report["consistent"])
        self.assertEqual(report["warnings"], [])

    def test_type_drift_is_an_error(self):
        report = compare_schemas(
            {
                "2025-07.parquet": {"tpep_pickup_datetime": "timestamp_ntz", "passenger_count": "bigint"},
                "2025-08.parquet": {"tpep_pickup_datetime": "timestamp_ntz", "passenger_count": "double"},
            },
            self.REQUIRED,
        )
        self.assertFalse(report["consistent"])
        self.assertIn("passenger_count", report["errors"][0])
        self.assertIn("2025-08.parquet", report["errors"][0])

    def test_missing_required_column_is_an_error_but_optional_is_a_warning(self):
        report = compare_schemas(
            {
                "a.parquet": {"tpep_pickup_datetime": "timestamp", "passenger_count": "bigint", "cbd_congestion_fee": "double"},
                "b.parquet": {"tpep_pickup_datetime": "timestamp"},
            },
            self.REQUIRED,
        )
        self.assertTrue(any("passenger_count missing from b.parquet" in e for e in report["errors"]))
        self.assertTrue(any("cbd_congestion_fee missing from b.parquet" in w for w in report["warnings"]))

    def test_case_only_rename_is_a_warning(self):
        report = compare_schemas(
            {
                "a.parquet": {"tpep_pickup_datetime": "timestamp", "passenger_count": "bigint", "Airport_fee": "double"},
                "b.parquet": {"tpep_pickup_datetime": "timestamp", "passenger_count": "bigint", "airport_fee": "double"},
            },
            self.REQUIRED,
        )
        self.assertTrue(report["consistent"])
        self.assertTrue(any("Airport_fee, airport_fee" in w for w in report["warnings"]))


class UtilisationTests(unittest.TestCase):
    def test_cpu_and_heap_ratios(self):
        stages = [
            {"status": "COMPLETE", "numCompleteTasks": 8, "executorCpuTime": 30 * 10 ** 9,
             "executorRunTime": 60_000, "jvmGcTime": 2_000, "diskBytesSpilled": 5},
            {"status": "COMPLETE", "numCompleteTasks": 2, "executorCpuTime": 10 * 10 ** 9,
             "executorRunTime": 20_000, "jvmGcTime": 0, "diskBytesSpilled": 0},
            {"status": "SKIPPED", "executorCpuTime": 999 * 10 ** 9},
        ]
        executors = [
            {"id": "driver", "peakMemoryMetrics": {"JVMHeapMemory": 9 * 1024 ** 3}},
            {"id": "1", "peakMemoryMetrics": {"JVMHeapMemory": 4 * 1024 ** 3}},
            {"id": "2", "peakMemoryMetrics": {"JVMHeapMemory": 5 * 1024 ** 3}},
        ]
        result = summarise_utilisation(
            stages, executors, job_seconds=10, p=8, heap_bytes=parse_memory("10g"), single_node=False
        )
        self.assertEqual(result["stages"], 2)
        self.assertEqual(result["tasks"], 10)
        self.assertAlmostEqual(result["executor_cpu_seconds"], 40)
        self.assertAlmostEqual(result["cpu_utilisation"], 40 / 80)
        self.assertAlmostEqual(result["task_slot_occupancy"], 80 / 80)
        self.assertEqual(result["disk_spill_bytes"], 5)
        self.assertEqual(result["driver_peak_heap_bytes"], 9 * 1024 ** 3)
        self.assertAlmostEqual(result["peak_heap_fraction"], 0.5)

    def test_single_node_counts_the_driver_as_the_executor(self):
        executors = [{"id": "driver", "peakMemoryMetrics": {"JVMHeapMemory": 2 * 1024 ** 3}}]
        result = summarise_utilisation(
            [], executors, job_seconds=None, p=4, heap_bytes=parse_memory("8g"), single_node=True
        )
        self.assertAlmostEqual(result["peak_heap_fraction"], 0.25)
        self.assertIsNone(result["cpu_utilisation"])

    def test_parse_memory(self):
        self.assertEqual(parse_memory("10g"), 10 * 1024 ** 3)
        self.assertEqual(parse_memory("7284m"), 7284 * 1024 ** 2)
        self.assertIsNone(parse_memory("lots"))


class AnalysisTests(unittest.TestCase):
    def test_summary_keeps_failures_out_of_means_but_reports_them(self):
        design = load_design()
        runs = []
        for replicate, seconds in enumerate([10, 12, 14], start=1):
            runs.append(_success("S", "C1", replicate, seconds, input_bytes=1024 ** 3))
        for replicate in (1, 2, 3):
            runs.append(_success("S", "C2", replicate, 6, input_bytes=1024 ** 3))
        runs.append(
            {
                "run_id": "S_C2_R9",
                "dataset_size_id": "S",
                "configuration_id": "C2",
                "status": "failed",
                "error": "executor lost",
                "job_seconds": 999,
            }
        )
        summary = summarise(runs, design)
        small_baseline = _cell(summary, "S", "C1")
        small_distributed = _cell(summary, "S", "C2")
        self.assertAlmostEqual(small_baseline["job_seconds"]["mean"], 12)
        self.assertAlmostEqual(small_distributed["speedup_vs_baseline"], 2)
        self.assertAlmostEqual(small_distributed["parallel_efficiency"], 0.25)
        self.assertEqual(summary["excluded_from_means"][0]["run_id"], "S_C2_R9")
        self.assertIn("S_C2_R9", render_table(summary))

    def test_unvalidated_and_dry_runs_are_kept_out_of_means(self):
        design = load_design()
        runs = [_success("S", "C1", 1, 10, input_bytes=1024 ** 3)]
        unvalidated = _success("S", "C1", 2, 1000, input_bytes=1024 ** 3)
        del unvalidated["cluster_validated"]
        dry = dict(_success("S", "C1", 3, 2000, input_bytes=1024 ** 3), status="dry_run", cluster_validated=False)
        summary = summarise(runs + [unvalidated, dry], design)
        self.assertAlmostEqual(_cell(summary, "S", "C1")["job_seconds"]["mean"], 10)
        excluded = {run["run_id"] for run in summary["excluded_from_means"]}
        self.assertEqual(excluded, {"S_C1_R2", "S_C1_R3"})

    def test_charts_render_from_partial_results(self):
        from experiments.charts import render_charts

        design = load_design()
        runs = [_success("S", "C1", r, 10 + r, input_bytes=40 * 1024 ** 2) for r in (1, 2)]
        runs.append(_success("S", "C2", 1, 8, input_bytes=40 * 1024 ** 2))
        summary = summarise(runs, design)
        with tempfile.TemporaryDirectory() as directory:
            written = {path.name for path in render_charts(summary, Path(directory))}
            table = (Path(directory) / "results_table.csv").read_text(encoding="utf-8").splitlines()
        self.assertIn("fig1_time_vs_size.png", written)
        self.assertIn("fig3_speedup.png", written)
        self.assertNotIn("fig5_cpu_utilisation.png", written)  # no utilisation data in these runs
        self.assertEqual(len(table), 1 + 9)  # header + every design cell, filled or not

    def test_summary_round_trip_writes_json(self):
        design = load_design()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "summary.json"
            path.write_text(json.dumps(summarise([], design)))
            self.assertIn("cells", json.loads(path.read_text(encoding="utf-8")))


def _success(size: str, configuration: str, replicate: int, seconds: float, input_bytes: int) -> dict:
    from experiments.metrics import cost_per_run, throughput_mb_per_s, to_gbp

    nodes = 1 if configuration == "C1" else 3
    return {
        "run_id": f"{size}_{configuration}_R{replicate}",
        "dataset_size_id": size,
        "configuration_id": configuration,
        "status": "success",
        "cluster_validated": True,
        "job_seconds": seconds,
        "input_bytes": input_bytes,
        "throughput_mb_per_s": throughput_mb_per_s(input_bytes, seconds),
        "cost_gbp_estimate": cost_per_run(seconds, to_gbp(0.451, 0.768346), nodes),
    }


def _cell(summary: dict, size: str, configuration: str) -> dict:
    for cell in summary["cells"]:
        if cell["dataset_size_id"] == size and cell["configuration_id"] == configuration:
            return cell
    raise AssertionError(f"Missing cell {size} {configuration}")


if __name__ == "__main__":
    unittest.main()
