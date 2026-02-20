# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: Weekly Summary Statistics
# MAGIC Aggregates silver data into weekly summaries per route covering
# MAGIC fleet activity, speed profiles, and delay distributions.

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

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.gold_weekly_route_summary AS
SELECT
    date_trunc('WEEK', ingestion_date)            AS week_start,
    route_id,
    COUNT(DISTINCT vehicle_id)                     AS unique_vehicles,
    COUNT(DISTINCT trip_id)                        AS unique_trips,
    COUNT(*)                                       AS total_observations,
    ROUND(AVG(speed), 2)                           AS avg_speed_kmh,
    ROUND(MAX(speed), 2)                           AS max_speed_kmh,
    ROUND(PERCENTILE(speed, 0.50), 2)              AS median_speed_kmh,
    ROUND(PERCENTILE(speed, 0.95), 2)              AS p95_speed_kmh,
    ROUND(AVG(latitude), 6)                        AS centroid_lat,
    ROUND(AVG(longitude), 6)                       AS centroid_lon,
    MIN(feed_timestamp)                            AS earliest_observation,
    MAX(feed_timestamp)                            AS latest_observation
FROM {catalog}.{schema}.silver_vehicle_positions
WHERE route_id IS NOT NULL
GROUP BY 1, 2
ORDER BY week_start DESC, total_observations DESC
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.{schema}.gold_weekly_delay_summary AS
SELECT
    date_trunc('WEEK', ingestion_date)             AS week_start,
    route_id,
    COUNT(DISTINCT trip_id)                        AS unique_trips,
    COUNT(*)                                       AS total_updates,
    ROUND(AVG(delay_seconds), 1)                   AS avg_delay_seconds,
    ROUND(MAX(delay_seconds), 1)                   AS max_delay_seconds,
    ROUND(MIN(delay_seconds), 1)                   AS min_delay_seconds,
    ROUND(PERCENTILE(delay_seconds, 0.50), 1)      AS median_delay_seconds,
    ROUND(PERCENTILE(delay_seconds, 0.95), 1)      AS p95_delay_seconds,
    SUM(CASE WHEN delay_seconds > 300 THEN 1 ELSE 0 END) AS trips_delayed_5min_plus,
    SUM(CASE WHEN delay_seconds < -60 THEN 1 ELSE 0 END) AS trips_early_1min_plus
FROM {catalog}.{schema}.silver_trip_updates
WHERE route_id IS NOT NULL
GROUP BY 1, 2
ORDER BY week_start DESC, avg_delay_seconds DESC
""")

# COMMAND ----------

spark.sql(f"SELECT * FROM {catalog}.{schema}.gold_weekly_route_summary LIMIT 20").display()

# COMMAND ----------

spark.sql(f"SELECT * FROM {catalog}.{schema}.gold_weekly_delay_summary LIMIT 20").display()
