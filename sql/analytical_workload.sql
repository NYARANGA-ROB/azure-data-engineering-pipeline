-- Fixed analytical workload from Chapter 3.
-- The timed implementation is experiments/workload.py. These queries are the
-- same three aggregates, for checking a Parquet output that has already been
-- cleaned. File format is Parquet for both the trip input and these outputs.
--
-- summary:            one row for the whole subset
-- by_period:          one row per pickup year and month
-- by_pickup_location: one row per PULocationID

SELECT
    COUNT(*) AS trip_count,
    AVG(trip_distance) AS avg_trip_distance,
    SUM(fare_amount) AS fare_total,
    SUM(total_amount) AS total_amount_sum
FROM cleaned_trips;

SELECT
    pickup_year,
    pickup_month,
    COUNT(*) AS trip_count,
    AVG(trip_distance) AS avg_trip_distance,
    SUM(fare_amount) AS fare_total,
    SUM(total_amount) AS total_amount_sum
FROM cleaned_trips
GROUP BY pickup_year, pickup_month;

SELECT
    PULocationID,
    COUNT(*) AS trip_count,
    AVG(trip_distance) AS avg_trip_distance,
    SUM(fare_amount) AS fare_total,
    SUM(total_amount) AS total_amount_sum
FROM cleaned_trips
GROUP BY PULocationID;
