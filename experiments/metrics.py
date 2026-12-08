"""Performance metrics from Chapter 3.

Throughput is input megabytes divided by job seconds.
Cost uses the published hourly price, the number of machines, and job seconds.
Speed-up and parallel efficiency use the single-node baseline at the same dataset size.
"""

from __future__ import annotations

import math
import statistics
from typing import Iterable, Mapping, Optional


BYTES_PER_MB = 1024 * 1024


def throughput_mb_per_s(input_bytes: Optional[float], job_seconds: Optional[float]) -> Optional[float]:
    if input_bytes is None or job_seconds is None or job_seconds <= 0:
        return None
    return (input_bytes / BYTES_PER_MB) / job_seconds


def cost_per_run(
    job_seconds: Optional[float],
    hourly_price_per_node: float,
    node_count: int,
) -> Optional[float]:
    """hourly price x allocated machines x execution seconds / 3600."""
    if job_seconds is None or job_seconds < 0 or node_count <= 0:
        return None
    return hourly_price_per_node * node_count * job_seconds / 3600.0


def hourly_price_per_node(vm_hourly: float, dbu_per_node_hour: float, dbu_price: float) -> float:
    return vm_hourly + dbu_per_node_hour * dbu_price


def to_gbp(amount_usd: float, gbp_per_usd: float) -> float:
    return amount_usd * gbp_per_usd


def node_count(configuration: Mapping) -> int:
    return int(configuration["driver_nodes"]) + int(configuration["workers"])


def speedup(baseline_seconds: Optional[float], config_seconds: Optional[float]) -> Optional[float]:
    if baseline_seconds is None or config_seconds is None or config_seconds <= 0:
        return None
    return baseline_seconds / config_seconds


def parallel_efficiency(speedup_value: Optional[float], p: Optional[float]) -> Optional[float]:
    if speedup_value is None or p is None or p <= 0:
        return None
    return speedup_value / p


def cost_per_gb(cost: Optional[float], input_bytes: Optional[float]) -> Optional[float]:
    if cost is None or input_bytes is None or input_bytes <= 0:
        return None
    return cost / (input_bytes / (1024 ** 3))


def describe(values: Iterable[float]) -> Optional[dict]:
    sample = [float(v) for v in values]
    if not sample:
        return None
    mean = statistics.fmean(sample)
    stdev = statistics.stdev(sample) if len(sample) >= 2 else None
    low = min(sample)
    high = max(sample)
    return {
        "n": len(sample),
        "mean": mean,
        "stdev": stdev,
        "min": low,
        "max": high,
        "range": high - low,
    }


def percentage_difference(value: Optional[float], baseline: Optional[float]) -> Optional[float]:
    if value is None or baseline is None or baseline == 0 or math.isnan(baseline):
        return None
    return (value - baseline) / baseline * 100.0
