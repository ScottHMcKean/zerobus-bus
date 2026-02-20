# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: Anomaly Detection
# MAGIC Flags anomalous bus behavior using simple statistical thresholds:
# MAGIC - Speed outliers (per route, z-score > 3)
# MAGIC - Delay outliers (per route, z-score > 3)
# MAGIC - Stale vehicles (no update in > 5 min while trip is active)

# COMMAND ----------

import yaml, os

_nb_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else os.getcwd()
_config_path = os.path.join(_nb_dir, "..", "config.yaml")
if not os.path.exists(_config_path):
    _config_path = os.path.join(os.getcwd(), "config.yaml")

with open(_config_path) as f:
    config = yaml.safe_load(f)

catalog = config["catalog"]
schema = config["schema"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Speed anomalies
# MAGIC Vehicles reporting speeds far outside the route norm.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.gold_speed_anomalies AS
WITH route_stats AS (
    SELECT
        route_id,
        AVG(speed)    AS mean_speed,
        STDDEV(speed) AS std_speed
    FROM {catalog}.{schema}.silver_vehicle_positions
    WHERE speed IS NOT NULL AND speed > 0
    GROUP BY route_id
    HAVING STDDEV(speed) > 0
)
SELECT
    vp.ingested_at_utc,
    vp.ingestion_date,
    vp.vehicle_id,
    vp.route_id,
    vp.trip_id,
    vp.speed,
    vp.latitude,
    vp.longitude,
    rs.mean_speed,
    rs.std_speed,
    ROUND((vp.speed - rs.mean_speed) / rs.std_speed, 2) AS z_score
FROM {catalog}.{schema}.silver_vehicle_positions vp
JOIN route_stats rs ON vp.route_id = rs.route_id
WHERE vp.speed IS NOT NULL
  AND ABS(vp.speed - rs.mean_speed) / rs.std_speed > 3
ORDER BY vp.ingested_at_utc DESC
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delay anomalies
# MAGIC Trip updates with extreme delays relative to the route average.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.gold_delay_anomalies AS
WITH route_delay_stats AS (
    SELECT
        route_id,
        AVG(delay_seconds)    AS mean_delay,
        STDDEV(delay_seconds) AS std_delay
    FROM {catalog}.{schema}.silver_trip_updates
    WHERE delay_seconds IS NOT NULL
    GROUP BY route_id
    HAVING STDDEV(delay_seconds) > 0
)
SELECT
    tu.ingested_at_utc,
    tu.ingestion_date,
    tu.vehicle_id,
    tu.route_id,
    tu.trip_id,
    tu.delay_seconds,
    rds.mean_delay,
    rds.std_delay,
    ROUND((tu.delay_seconds - rds.mean_delay) / rds.std_delay, 2) AS z_score
FROM {catalog}.{schema}.silver_trip_updates tu
JOIN route_delay_stats rds ON tu.route_id = rds.route_id
WHERE tu.delay_seconds IS NOT NULL
  AND ABS(tu.delay_seconds - rds.mean_delay) / rds.std_delay > 3
ORDER BY tu.ingested_at_utc DESC
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stale vehicle detection
# MAGIC Vehicles with large gaps between consecutive position reports
# MAGIC while supposedly on an active trip.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.gold_stale_vehicles AS
WITH ordered AS (
    SELECT
        vehicle_id,
        route_id,
        trip_id,
        ingested_at_utc,
        ingestion_date,
        latitude,
        longitude,
        LAG(ingested_at_utc) OVER (
            PARTITION BY vehicle_id, trip_id ORDER BY ingested_at_utc
        ) AS prev_ingested_at
    FROM {catalog}.{schema}.silver_vehicle_positions
    WHERE vehicle_id IS NOT NULL AND trip_id IS NOT NULL
)
SELECT
    vehicle_id,
    route_id,
    trip_id,
    ingested_at_utc,
    ingestion_date,
    prev_ingested_at,
    TIMESTAMPDIFF(SECOND, prev_ingested_at, ingested_at_utc) AS gap_seconds,
    latitude,
    longitude
FROM ordered
WHERE prev_ingested_at IS NOT NULL
  AND TIMESTAMPDIFF(SECOND, prev_ingested_at, ingested_at_utc) > 300
ORDER BY gap_seconds DESC
""")

# COMMAND ----------

spark.sql(f"SELECT COUNT(*) AS speed_anomalies FROM {catalog}.{schema}.gold_speed_anomalies").display()
spark.sql(f"SELECT COUNT(*) AS delay_anomalies FROM {catalog}.{schema}.gold_delay_anomalies").display()
spark.sql(f"SELECT COUNT(*) AS stale_events FROM {catalog}.{schema}.gold_stale_vehicles").display()
