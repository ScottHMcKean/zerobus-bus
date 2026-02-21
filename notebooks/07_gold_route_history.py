# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: Route History Per Trip
# MAGIC Reconstructs the ordered stop-by-stop history for each trip,
# MAGIC with arrival/departure times and cumulative delay.

# COMMAND ----------

import yaml, os

_nb_dir = (
    os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else os.getcwd()
)
_config_path = os.path.join(_nb_dir, "..", "config.yaml")
if not os.path.exists(_config_path):
    _config_path = os.path.join(os.getcwd(), "config.yaml")

with open(_config_path) as f:
    config = yaml.safe_load(f)

catalog = config["catalog"]
schema = config["schema"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Trip route history
# MAGIC One row per stop per trip with ordered sequence and timing.

# COMMAND ----------

spark.sql(
    f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.gold_trip_route_history AS
WITH grouped AS (
    SELECT
        trip_id,
        route_id,
        ingestion_date,
        stop_id,
        stop_sequence,
        arrival_time,
        arrival_delay_seconds,
        departure_time,
        departure_delay_seconds,
        MIN(ingested_at_utc) AS first_reported_at,
        MAX(ingested_at_utc) AS last_reported_at,
        COUNT(*) AS report_count
    FROM {catalog}.{schema}.silver_stop_time_updates
    WHERE trip_id IS NOT NULL AND stop_sequence IS NOT NULL
    GROUP BY trip_id, route_id, ingestion_date, stop_id, stop_sequence,
             arrival_time, arrival_delay_seconds, departure_time, departure_delay_seconds
)
SELECT
    *,
    arrival_delay_seconds - LAG(arrival_delay_seconds) OVER (
        PARTITION BY trip_id, ingestion_date ORDER BY stop_sequence
    ) AS incremental_delay_change
FROM grouped
ORDER BY trip_id, ingestion_date, stop_sequence
"""
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Trip position trace
# MAGIC Ordered GPS trail for each trip from vehicle position data.

# COMMAND ----------

spark.sql(
    f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.gold_trip_position_trace AS
SELECT
    trip_id,
    route_id,
    vehicle_id,
    ingestion_date,
    feed_timestamp,
    latitude,
    longitude,
    bearing,
    speed,
    current_stop_sequence,
    stop_id,
    current_status,
    ROW_NUMBER() OVER (
        PARTITION BY trip_id, ingestion_date
        ORDER BY feed_timestamp
    ) AS position_seq
FROM {catalog}.{schema}.silver_vehicle_positions
WHERE trip_id IS NOT NULL
ORDER BY trip_id, ingestion_date, feed_timestamp
"""
)

# COMMAND ----------

spark.sql(
    f"""
SELECT trip_id, route_id, ingestion_date,
       COUNT(*) AS stops,
       MIN(arrival_delay_seconds) AS min_delay,
       MAX(arrival_delay_seconds) AS max_delay
FROM {catalog}.{schema}.gold_trip_route_history
GROUP BY 1, 2, 3
ORDER BY ingestion_date DESC, stops DESC
LIMIT 20
"""
).display()

# COMMAND ----------

spark.sql(
    f"""
SELECT trip_id, route_id, vehicle_id, ingestion_date,
       COUNT(*) AS positions,
       ROUND(AVG(speed), 1) AS avg_speed
FROM {catalog}.{schema}.gold_trip_position_trace
GROUP BY 1, 2, 3, 4
ORDER BY ingestion_date DESC, positions DESC
LIMIT 20
"""
).display()
