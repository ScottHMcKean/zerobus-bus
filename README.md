# zerobus-bus

IoT bus telemetry processing demo using ZeroBUS to ingest GTFS-RT data from the STM transit API into Databricks with a medallion architecture.

## Architecture

```
STM GTFS-RT API
    |
    v  (ZeroBUS SDK - 15s polling)
Bronze: bronze_vehicle_positions, bronze_trip_updates
    |
    v  (DLT streaming pipeline)
Silver: flattened positions, trip updates, stop times, 1min/5min aggregations
    |
    v  (batch jobs)
Gold: weekly summaries, anomaly detection, trip route history
```

## Structure

```
config.yaml              -- catalog/schema configuration (shm.bus)
databricks.yml           -- Databricks Asset Bundle definition
notebooks/
  01_create_bronze_tables.py   -- DDL for bronze tables
  02_ingest_vehicle_positions.py -- continuous ZeroBUS ingestion (vehicle positions)
  03_ingest_trip_updates.py      -- continuous ZeroBUS ingestion (trip updates)
  04_silver_pipeline.py          -- DLT pipeline: flatten + time series agg
  05_gold_weekly_summary.py      -- weekly route/delay statistics
  06_gold_anomaly_detection.py   -- speed/delay/stale anomalies (z-score)
  07_gold_route_history.py       -- per-trip stop history + GPS trace
```

## Setup

```bash
uv sync
databricks bundle deploy -t dev
```

### Required secrets (scope: `shm`)

| Key | Description |
|---|---|
| `stm-api-key` | STM GTFS-RT API key |
| `sp-id` | Service principal client ID for ZeroBUS |
| `sp-auth` | Service principal client secret for ZeroBUS |

The ZeroBUS server endpoint and workspace URL are auto-derived from the cluster context.

## Running

1. Deploy the bundle: `databricks bundle deploy -t dev`
2. Run the bronze table setup job once
3. Start the two ingestion jobs (they run continuously)
4. Start the silver DLT pipeline
5. Run the gold refresh job on a schedule or ad-hoc
