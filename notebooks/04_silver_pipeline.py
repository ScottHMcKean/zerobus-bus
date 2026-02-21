# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Pipeline (DLT)
# MAGIC Reads bronze tables via streaming and produces flattened, time-series-ready
# MAGIC silver tables with 1-minute and 5-minute aggregation windows.

# COMMAND ----------

import dlt
from pyspark.sql.functions import (
    col,
    explode,
    window,
    avg,
    max as spark_max,
    min as spark_min,
    count,
    approx_count_distinct,
    first,
    last,
    lit,
)

CATALOG = "shm"
SCHEMA = "bus"
BRONZE_VP = f"{CATALOG}.{SCHEMA}.bronze_vehicle_positions"
BRONZE_TU = f"{CATALOG}.{SCHEMA}.bronze_trip_updates"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Flattened vehicle positions

# COMMAND ----------


@dlt.table(
    comment="Flattened vehicle positions from bronze",
    table_properties={"quality": "silver"},
    partition_cols=["ingestion_date"],
)
def silver_vehicle_positions():
    return spark.readStream.table(BRONZE_VP).select(
        col("file_id"),
        col("ingested_at_utc"),
        col("ingestion_date"),
        col("header_timestamp").alias("feed_timestamp"),
        col("entity_id"),
        col("payload.vehicle.trip.trip_id").alias("trip_id"),
        col("payload.vehicle.trip.route_id").alias("route_id"),
        col("payload.vehicle.trip.direction_id").alias("direction_id"),
        col("payload.vehicle.trip.start_time").alias("start_time"),
        col("payload.vehicle.trip.start_date").alias("start_date"),
        col("payload.vehicle.vehicle.id").alias("vehicle_id"),
        col("payload.vehicle.vehicle.label").alias("vehicle_label"),
        col("payload.vehicle.position.latitude").alias("latitude"),
        col("payload.vehicle.position.longitude").alias("longitude"),
        col("payload.vehicle.position.bearing").alias("bearing"),
        col("payload.vehicle.position.speed").alias("speed"),
        col("payload.vehicle.current_stop_sequence").alias("current_stop_sequence"),
        col("payload.vehicle.stop_id").alias("stop_id"),
        col("payload.vehicle.current_status").alias("current_status"),
        col("payload.vehicle.timestamp").alias("vehicle_timestamp"),
        col("payload.vehicle.occupancy_status").alias("occupancy_status"),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Flattened trip updates

# COMMAND ----------


@dlt.table(
    comment="Flattened trip updates from bronze",
    table_properties={"quality": "silver"},
    partition_cols=["ingestion_date"],
)
def silver_trip_updates():
    return spark.readStream.table(BRONZE_TU).select(
        col("file_id"),
        col("ingested_at_utc"),
        col("ingestion_date"),
        col("header_timestamp").alias("feed_timestamp"),
        col("entity_id"),
        col("payload.trip_update.trip.trip_id").alias("trip_id"),
        col("payload.trip_update.trip.route_id").alias("route_id"),
        col("payload.trip_update.trip.direction_id").alias("direction_id"),
        col("payload.trip_update.trip.start_time").alias("start_time"),
        col("payload.trip_update.trip.start_date").alias("start_date"),
        col("payload.trip_update.vehicle.id").alias("vehicle_id"),
        col("payload.trip_update.vehicle.label").alias("vehicle_label"),
        col("payload.trip_update.timestamp").alias("trip_update_timestamp"),
        col("payload.trip_update.delay").alias("delay_seconds"),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Exploded stop time updates

# COMMAND ----------


@dlt.table(
    comment="Stop time updates exploded from bronze trip updates",
    table_properties={"quality": "silver"},
    partition_cols=["ingestion_date"],
)
def silver_stop_time_updates():
    df = spark.readStream.table(BRONZE_TU)
    exploded = df.select(
        col("file_id"),
        col("ingested_at_utc"),
        col("ingestion_date"),
        col("entity_id"),
        col("payload.trip_update.trip.trip_id").alias("trip_id"),
        col("payload.trip_update.trip.route_id").alias("route_id"),
        explode(col("payload.trip_update.stop_time_update")).alias("stu"),
    )
    return exploded.select(
        "file_id",
        "ingested_at_utc",
        "ingestion_date",
        "entity_id",
        "trip_id",
        "route_id",
        col("stu.stop_sequence").alias("stop_sequence"),
        col("stu.stop_id").alias("stop_id"),
        col("stu.arrival.delay").alias("arrival_delay_seconds"),
        col("stu.arrival.time").alias("arrival_time"),
        col("stu.departure.delay").alias("departure_delay_seconds"),
        col("stu.departure.time").alias("departure_time"),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1-minute speed/position aggregation per vehicle

# COMMAND ----------


@dlt.table(
    comment="1-minute speed and position aggregation per vehicle",
    table_properties={"quality": "silver"},
)
def silver_vehicle_1min_agg():
    vp = spark.readStream.table(BRONZE_VP)
    return (
        vp.withWatermark("ingested_at_utc", "5 minutes")
        .groupBy(
            window(col("ingested_at_utc"), "1 minute").alias("time_window"),
            col("payload.vehicle.vehicle.id").alias("vehicle_id"),
            col("payload.vehicle.trip.route_id").alias("route_id"),
        )
        .agg(
            avg(col("payload.vehicle.position.speed")).alias("avg_speed"),
            spark_max(col("payload.vehicle.position.speed")).alias("max_speed"),
            avg(col("payload.vehicle.position.latitude")).alias("avg_latitude"),
            avg(col("payload.vehicle.position.longitude")).alias("avg_longitude"),
            count("*").alias("observation_count"),
            first(col("payload.vehicle.position.bearing")).alias("first_bearing"),
            last(col("payload.vehicle.position.bearing")).alias("last_bearing"),
        )
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## 5-minute delay aggregation per route

# COMMAND ----------


@dlt.table(
    comment="5-minute delay aggregation per route from trip updates",
    table_properties={"quality": "silver"},
)
def silver_route_5min_delay():
    tu = spark.readStream.table(BRONZE_TU)
    return (
        tu.withWatermark("ingested_at_utc", "10 minutes")
        .groupBy(
            window(col("ingested_at_utc"), "5 minutes").alias("time_window"),
            col("payload.trip_update.trip.route_id").alias("route_id"),
        )
        .agg(
            avg(col("payload.trip_update.delay")).alias("avg_delay_seconds"),
            spark_max(col("payload.trip_update.delay")).alias("max_delay_seconds"),
            spark_min(col("payload.trip_update.delay")).alias("min_delay_seconds"),
            approx_count_distinct(col("payload.trip_update.trip.trip_id")).alias(
                "active_trips"
            ),
            count("*").alias("update_count"),
        )
    )
