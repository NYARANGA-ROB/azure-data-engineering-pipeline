"""CPU and memory utilisation for the timed section of a trial.

The timed workload runs under its own Spark job group. Afterwards the jobs in
that group are looked up with Spark's status tracker, and the per-stage task
metrics are read from Spark's monitoring REST API on the driver
(/api/v1/applications/<app>/stages/<id>). Executor memory peaks come from
/api/v1/applications/<app>/executors.

Definitions (p = cores available to tasks, as in design.json):

  cpu_utilisation       = executor CPU seconds / (job_seconds x p)
  task_slot_occupancy   = task run seconds     / (job_seconds x p)
  peak_heap_fraction    = highest executor peak JVM heap / configured heap

CPU utilisation counts only time tasks spent on the CPU, so waiting for
storage reads or shuffle shows up as the gap between the two ratios. The heap
peak is the executor's peak since it started, so on a cluster that has already
run other trials it can come from an earlier run; spill bytes are per trial.
Memory peaks are sampled every spark.executor.metrics.pollingInterval (set to
1s in the cluster specs) and reported on heartbeats.
Any metric that cannot be read is left null and the reason is recorded.
"""

from __future__ import annotations

import json
import re
import time
import urllib.request
from typing import Iterable, Mapping, Optional

_SIZE_UNITS = {"k": 1024, "m": 1024 ** 2, "g": 1024 ** 3, "t": 1024 ** 4}


def parse_memory(text: Optional[str]) -> Optional[int]:
    """Parse a Spark memory setting such as '10g' or '7284m' into bytes."""
    if not text:
        return None
    match = re.fullmatch(r"\s*(\d+)\s*([kmgt])?b?\s*", str(text).lower())
    if not match:
        return None
    number, unit = match.groups()
    return int(number) * _SIZE_UNITS.get(unit or "", 1)


def summarise_utilisation(
    stage_attempts: Iterable[Mapping],
    executors: Iterable[Mapping],
    *,
    job_seconds: Optional[float],
    p: Optional[int],
    heap_bytes: Optional[int],
    single_node: bool,
) -> dict:
    """Turn REST payloads into the utilisation fields stored on each run."""
    cpu_ns = run_ms = gc_ms = 0
    shuffle_read = shuffle_write = memory_spill = disk_spill = 0
    stage_count = task_count = 0
    for stage in stage_attempts:
        if stage.get("status") not in {"COMPLETE", "FAILED"}:
            continue
        stage_count += 1
        task_count += int(stage.get("numCompleteTasks") or 0)
        cpu_ns += int(stage.get("executorCpuTime") or 0)
        run_ms += int(stage.get("executorRunTime") or 0)
        gc_ms += int(stage.get("jvmGcTime") or 0)
        shuffle_read += int(stage.get("shuffleReadBytes") or 0)
        shuffle_write += int(stage.get("shuffleWriteBytes") or 0)
        memory_spill += int(stage.get("memoryBytesSpilled") or 0)
        disk_spill += int(stage.get("diskBytesSpilled") or 0)

    cpu_seconds = cpu_ns / 1e9
    run_seconds = run_ms / 1000.0
    capacity = None
    if job_seconds and p and job_seconds > 0 and p > 0:
        capacity = job_seconds * p

    # In single-node mode the driver is the only executor. Otherwise the
    # driver runs no tasks and is reported apart from the workers.
    peaks = {}
    driver_peak = None
    for executor in executors:
        metrics = executor.get("peakMemoryMetrics") or {}
        heap = metrics.get("JVMHeapMemory")
        if not heap:  # 0 means no heartbeat has reported memory yet
            continue
        if executor.get("id") == "driver" and not single_node:
            driver_peak = int(heap)
        else:
            peaks[str(executor.get("id"))] = int(heap)
    peak_heap = max(peaks.values()) if peaks else None

    return {
        "stages": stage_count,
        "tasks": task_count,
        "executor_cpu_seconds": cpu_seconds,
        "task_run_seconds": run_seconds,
        "gc_seconds": gc_ms / 1000.0,
        "cpu_utilisation": None if capacity is None else cpu_seconds / capacity,
        "task_slot_occupancy": None if capacity is None else run_seconds / capacity,
        "shuffle_read_bytes": shuffle_read,
        "shuffle_write_bytes": shuffle_write,
        "memory_spill_bytes": memory_spill,
        "disk_spill_bytes": disk_spill,
        "executor_peak_heap_bytes": peaks or None,
        "driver_peak_heap_bytes": driver_peak,
        "peak_heap_bytes": peak_heap,
        "configured_heap_bytes": heap_bytes,
        "peak_heap_fraction": None
        if peak_heap is None or not heap_bytes
        else peak_heap / heap_bytes,
    }


def _get_json(url: str, timeout: float = 10.0):
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def _api_base(spark) -> str:
    ui = spark.sparkContext.uiWebUrl
    if not ui:
        raise RuntimeError("Spark UI is disabled, so the monitoring REST API is unavailable")
    return f"{ui.rstrip('/')}/api/v1/applications/{spark.sparkContext.applicationId}"


def configured_heap_bytes(spark, single_node: bool) -> Optional[int]:
    key = "spark.driver.memory" if single_node else "spark.executor.memory"
    try:
        return parse_memory(spark.conf.get(key, None))
    except Exception:
        return None


def collect_utilisation(
    spark,
    job_group: str,
    *,
    job_seconds: Optional[float],
    p: Optional[int],
    single_node: bool,
    settle_seconds: float = 15.0,
    heartbeat_wait_seconds: float = 11.0,
) -> dict:
    """Read the metrics of every stage the job group ran. Never raises."""
    try:
        tracker = spark.sparkContext.statusTracker()
        base = _api_base(spark)
        job_ids = list(tracker.getJobIdsForGroup(job_group))
        stage_ids = set()
        for job_id in job_ids:
            info = tracker.getJobInfo(job_id)
            if info is not None:
                stage_ids.update(info.stageIds)

        # The REST store is filled by an asynchronous listener, so give the
        # last stages a moment to report as complete.
        deadline = time.monotonic() + settle_seconds
        while True:
            attempts = []
            pending = False
            for stage_id in sorted(stage_ids):
                try:
                    payload = _get_json(f"{base}/stages/{stage_id}?details=false")
                except Exception:
                    continue  # a stage that never ran (skipped) has no entry
                for attempt in payload if isinstance(payload, list) else [payload]:
                    if attempt.get("status") == "ACTIVE":
                        pending = True
                    attempts.append(attempt)
            if not pending or time.monotonic() >= deadline:
                break
            time.sleep(1)

        # Executor memory peaks arrive with heartbeats (every 10 s by default),
        # so wait for one more before reading them. This is outside job_seconds.
        time.sleep(max(heartbeat_wait_seconds, 0))
        executors = _get_json(f"{base}/executors")
        summary = summarise_utilisation(
            attempts,
            executors,
            job_seconds=job_seconds,
            p=p,
            heap_bytes=configured_heap_bytes(spark, single_node),
            single_node=single_node,
        )
        summary["spark_jobs"] = len(job_ids)
        summary["error"] = None
        return summary
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}
