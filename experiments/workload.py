"""Fixed Spark workload timed by every experimental run.

Inputs and outputs are Parquet. The same cleaning rules and the same three
aggregations run for every dataset size and every cluster configuration.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


REQUIRED_COLUMNS = (
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "total_amount",
    "PULocationID",
)


def _aggregate_columns():
    return (
        F.count(F.lit(1)).alias("trip_count"),
        F.avg("trip_distance").alias("avg_trip_distance"),
        F.sum("fare_amount").alias("fare_total"),
        F.sum("total_amount").alias("total_amount_sum"),
    )


def validate_schema(frame: DataFrame) -> None:
    missing = [name for name in REQUIRED_COLUMNS if name not in frame.columns]
    if missing:
        raise ValueError(f"Input Parquet is missing required columns: {', '.join(missing)}")


def clean_and_transform(frame: DataFrame) -> DataFrame:
    validate_schema(frame)
    complete = frame.dropna(subset=list(REQUIRED_COLUMNS)).dropDuplicates()
    duration_seconds = F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")
    cleaned = complete.filter(
        (F.col("passenger_count") > 0)
        & (F.col("trip_distance") > 0)
        & (F.col("fare_amount") > 0)
        & (F.col("total_amount") > 0)
        & (duration_seconds > 0)
    )
    return cleaned.withColumn("pickup_year", F.year("tpep_pickup_datetime")).withColumn(
        "pickup_month", F.month("tpep_pickup_datetime")
    ).withColumn("trip_duration_minutes", F.round(duration_seconds / F.lit(60.0), 2))


def aggregate(frame: DataFrame) -> dict[str, DataFrame]:
    measures = _aggregate_columns()
    return {
        "summary": frame.agg(*measures),
        "by_period": frame.groupBy("pickup_year", "pickup_month").agg(*_aggregate_columns()),
        "by_pickup_location": frame.groupBy("PULocationID").agg(*_aggregate_columns()),
    }


def write_aggregates(aggregates: dict[str, DataFrame], output_path: str) -> None:
    for name, frame in aggregates.items():
        frame.write.mode("overwrite").parquet(f"{output_path.rstrip('/')}/{name}")
