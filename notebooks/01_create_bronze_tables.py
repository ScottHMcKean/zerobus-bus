# Databricks notebook source
# MAGIC %md
# MAGIC # Create Bronze Tables
# MAGIC Creates the bronze entity tables that ZeroBUS ingests into.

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
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# COMMAND ----------

spark.sql(
    f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.bronze_vehicle_positions (
  file_id STRING NOT NULL,
  entity_id STRING NOT NULL,
  entity_idx INT NOT NULL,
  ingested_at_utc TIMESTAMP NOT NULL,
  ingestion_date DATE NOT NULL,
  processed_at_utc TIMESTAMP NOT NULL,
  http_status_code INT,
  http_elapsed_ms INT,
  pb_path STRING,
  pb_byte_len INT,
  pb_sha256 STRING,
  header_timestamp TIMESTAMP,
  header_gtfs_realtime_version STRING,
  header_incrementality STRING,
  payload STRUCT<
    id: STRING,
    is_deleted: BOOLEAN,
    vehicle: STRUCT<
      trip: STRUCT<trip_id: STRING, route_id: STRING, direction_id: INT,
                   start_time: STRING, start_date: STRING, schedule_relationship: STRING>,
      vehicle: STRUCT<id: STRING, label: STRING, license_plate: STRING>,
      position: STRUCT<latitude: DOUBLE, longitude: DOUBLE, bearing: DOUBLE,
                       odometer: DOUBLE, speed: DOUBLE>,
      current_stop_sequence: INT, stop_id: STRING, current_status: STRING,
      timestamp: TIMESTAMP, congestion_level: STRING, occupancy_status: STRING
    >
  >
)
USING DELTA
PARTITIONED BY (ingestion_date)
COMMENT 'Bronze vehicle positions ingested via ZeroBUS'
"""
)

# COMMAND ----------

spark.sql(
    f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.bronze_trip_updates (
  file_id STRING NOT NULL,
  entity_id STRING NOT NULL,
  entity_idx INT NOT NULL,
  ingested_at_utc TIMESTAMP NOT NULL,
  ingestion_date DATE NOT NULL,
  processed_at_utc TIMESTAMP NOT NULL,
  http_status_code INT,
  http_elapsed_ms INT,
  pb_path STRING,
  pb_byte_len INT,
  pb_sha256 STRING,
  header_timestamp TIMESTAMP,
  header_gtfs_realtime_version STRING,
  header_incrementality STRING,
  payload STRUCT<
    id: STRING,
    is_deleted: BOOLEAN,
    trip_update: STRUCT<
      trip: STRUCT<trip_id: STRING, route_id: STRING, direction_id: INT,
                   start_time: STRING, start_date: STRING, schedule_relationship: STRING>,
      vehicle: STRUCT<id: STRING, label: STRING, license_plate: STRING>,
      stop_time_update: ARRAY<STRUCT<
        stop_sequence: INT, stop_id: STRING,
        arrival: STRUCT<delay: INT, time: TIMESTAMP, uncertainty: INT>,
        departure: STRUCT<delay: INT, time: TIMESTAMP, uncertainty: INT>,
        schedule_relationship: STRING
      >>,
      timestamp: TIMESTAMP,
      delay: INT
    >
  >
)
USING DELTA
PARTITIONED BY (ingestion_date)
COMMENT 'Bronze trip updates ingested via ZeroBUS'
"""
)

# COMMAND ----------

spark.sql(f"SHOW TABLES IN {catalog}.{schema} LIKE 'bronze_*'").display()
