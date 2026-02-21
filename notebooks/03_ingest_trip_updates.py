# Databricks notebook source
# MAGIC %pip install gtfs-realtime-bindings databricks-zerobus-ingest-sdk requests pyyaml databricks-sdk --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC # Ingest Trip Updates via ZeroBUS
# MAGIC Polls the STM GTFS-RT trip updates endpoint and writes decoded
# MAGIC entities to a Delta table via ZeroBUS streaming ingestion.
# MAGIC
# MAGIC **Secrets** (scope: `shm`):
# MAGIC - `stm-api-key` -- API key for the STM GTFS-RT API
# MAGIC - `sp-id` / `sp-auth` -- Service principal OAuth credentials for ZeroBUS

# COMMAND ----------

import base64
import hashlib
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import requests
import yaml
from databricks.sdk import WorkspaceClient
from google.transit import gtfs_realtime_pb2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("ingest_trip_updates")

# COMMAND ----------

_nb_dir = (
    os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else os.getcwd()
)
_config_path = os.path.join(_nb_dir, "..", "config.yaml")
if not os.path.exists(_config_path):
    _config_path = os.path.join(os.getcwd(), "config.yaml")

with open(_config_path) as f:
    config = yaml.safe_load(f)

CATALOG = config["catalog"]
SCHEMA = config["schema"]
TABLE = f"{CATALOG}.{SCHEMA}.bronze_trip_updates"

ENDPOINT = os.environ.get(
    "STM_TU_ENDPOINT",
    "https://api.stm.info/pub/od/gtfs-rt/ic/v2/tripUpdates",
)
INTERVAL = int(os.environ.get("POLL_INTERVAL_SECONDS", "15"))


def _get_secret(ws: WorkspaceClient, scope: str, key: str) -> str:
    """Retrieve a secret via the workspace client (base64-decoded)."""
    resp = ws.secrets.get_secret(scope=scope, key=key)
    return base64.b64decode(resp.value).decode("utf-8").strip()


ws = WorkspaceClient()
API_KEY = _get_secret(ws, "shm", "stm-api-key")

# ZeroBUS config -- per https://docs.databricks.com/aws/en/ingestion/zerobus-ingest
# Server endpoint: <workspace-id>.zerobus.<region>.azuredatabricks.net  (no https://)
# Workspace URL:   https://<instance>.azuredatabricks.net
_host = ws.config.host.rstrip("/")
ZEROBUS_WS_URL = _host if _host.startswith("https://") else f"https://{_host}"
ZEROBUS_SERVER = config.get("zerobus_endpoint")
if not ZEROBUS_SERVER:
    raise ValueError("Set zerobus_endpoint in config.yaml")
CLIENT_ID = _get_secret(ws, "shm", "sp-id")
CLIENT_SECRET = _get_secret(ws, "shm", "sp-auth")

# COMMAND ----------

from zerobus.sdk.sync import ZerobusSdk
from zerobus.sdk.shared import RecordType, StreamConfigurationOptions, TableProperties

sdk = ZerobusSdk(ZEROBUS_SERVER, ZEROBUS_WS_URL)
stream = sdk.create_stream(
    CLIENT_ID,
    CLIENT_SECRET,
    TableProperties(TABLE),
    StreamConfigurationOptions(
        record_type=RecordType.JSON, max_inflight_records=10000, recovery=True
    ),
)
logger.info(f"ZeroBUS stream created: {stream.stream_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingestion helpers

# COMMAND ----------


def fetch_feed(endpoint: str, api_key: str, timeout: int = 10) -> bytes:
    resp = requests.get(endpoint, headers={"apikey": api_key}, timeout=timeout)
    resp.raise_for_status()
    return resp.content


def to_epoch_micros(dt):
    """Convert datetime to epoch microseconds for ZeroBUS TIMESTAMP columns."""
    return int(dt.timestamp() * 1_000_000)


def to_epoch_days(dt):
    """Convert datetime/date to epoch days for ZeroBUS DATE columns."""
    from datetime import date as _date

    d = dt.date() if hasattr(dt, "date") else dt
    return (d - _date(1970, 1, 1)).days


def unix_to_epoch_micros(unix_ts):
    """Convert UNIX epoch seconds to microseconds for ZeroBUS TIMESTAMP."""
    return int(int(unix_ts) * 1_000_000) if unix_ts else None


def build_trip_update_row(
    entity, entity_idx, file_id, ingestion_time, header, pb_sha256, raw_len
):
    now = datetime.now(timezone.utc)

    tu = entity.trip_update if entity.HasField("trip_update") else None

    def trip_dict(t):
        if t is None:
            return None
        return {
            "trip_id": t.trip_id if t.HasField("trip_id") else None,
            "route_id": t.route_id if t.HasField("route_id") else None,
            "direction_id": t.direction_id if t.HasField("direction_id") else None,
            "start_time": t.start_time if t.HasField("start_time") else None,
            "start_date": t.start_date if t.HasField("start_date") else None,
            "schedule_relationship": (
                str(t.schedule_relationship)
                if t.HasField("schedule_relationship")
                else None
            ),
        }

    trip_update_data = None
    if tu:
        stop_time_updates = []
        for stu in tu.stop_time_update:
            arrival = None
            if stu.HasField("arrival"):
                arrival = {
                    "delay": (
                        stu.arrival.delay if stu.arrival.HasField("delay") else None
                    ),
                    "time": (
                        unix_to_epoch_micros(stu.arrival.time)
                        if stu.arrival.HasField("time")
                        else None
                    ),
                    "uncertainty": (
                        stu.arrival.uncertainty
                        if stu.arrival.HasField("uncertainty")
                        else None
                    ),
                }
            departure = None
            if stu.HasField("departure"):
                departure = {
                    "delay": (
                        stu.departure.delay if stu.departure.HasField("delay") else None
                    ),
                    "time": (
                        unix_to_epoch_micros(stu.departure.time)
                        if stu.departure.HasField("time")
                        else None
                    ),
                    "uncertainty": (
                        stu.departure.uncertainty
                        if stu.departure.HasField("uncertainty")
                        else None
                    ),
                }
            stop_time_updates.append(
                {
                    "stop_sequence": (
                        stu.stop_sequence if stu.HasField("stop_sequence") else None
                    ),
                    "stop_id": stu.stop_id if stu.HasField("stop_id") else None,
                    "arrival": arrival,
                    "departure": departure,
                    "schedule_relationship": (
                        str(stu.schedule_relationship)
                        if stu.HasField("schedule_relationship")
                        else None
                    ),
                }
            )

        trip_update_data = {
            "trip": trip_dict(tu.trip) if tu.HasField("trip") else None,
            "vehicle": (
                {
                    "id": (
                        tu.vehicle.id
                        if tu.HasField("vehicle") and tu.vehicle.HasField("id")
                        else None
                    ),
                    "label": (
                        tu.vehicle.label
                        if tu.HasField("vehicle") and tu.vehicle.HasField("label")
                        else None
                    ),
                    "license_plate": (
                        tu.vehicle.license_plate
                        if tu.HasField("vehicle")
                        and tu.vehicle.HasField("license_plate")
                        else None
                    ),
                }
                if tu.HasField("vehicle")
                else None
            ),
            "stop_time_update": stop_time_updates,
            "timestamp": (
                unix_to_epoch_micros(tu.timestamp) if tu.HasField("timestamp") else None
            ),
            "delay": tu.delay if tu.HasField("delay") else None,
        }

    header_ts = (
        unix_to_epoch_micros(header.timestamp) if header.HasField("timestamp") else None
    )

    return {
        "file_id": file_id,
        "entity_id": entity.id,
        "entity_idx": entity_idx,
        "ingested_at_utc": to_epoch_micros(ingestion_time),
        "ingestion_date": to_epoch_days(ingestion_time),
        "processed_at_utc": to_epoch_micros(now),
        "http_status_code": 200,
        "http_elapsed_ms": None,
        "pb_path": None,
        "pb_byte_len": raw_len,
        "pb_sha256": pb_sha256,
        "header_timestamp": header_ts,
        "header_gtfs_realtime_version": (
            header.gtfs_realtime_version
            if header.HasField("gtfs_realtime_version")
            else None
        ),
        "header_incrementality": (
            str(header.incrementality) if header.HasField("incrementality") else None
        ),
        "payload": {
            "id": entity.id,
            "is_deleted": entity.is_deleted if entity.HasField("is_deleted") else False,
            "trip_update": trip_update_data,
        },
    }


# COMMAND ----------

# MAGIC %md
# MAGIC ## Continuous ingestion loop

# COMMAND ----------


def ingest_once():
    file_id = str(uuid.uuid4())
    ingestion_time = datetime.now(timezone.utc)

    raw = fetch_feed(ENDPOINT, API_KEY)
    sha = hashlib.sha256(raw).hexdigest()

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(raw)

    rows = []
    for idx, entity in enumerate(feed.entity):
        rows.append(
            build_trip_update_row(
                entity, idx, file_id, ingestion_time, feed.header, sha, len(raw)
            )
        )

    for row in rows:
        stream.ingest_record(row)
    stream.flush()

    logger.info(f"Ingested {len(rows)} trip updates (file_id={file_id[:8]}...)")
    return len(rows)


RUN_DURATION_SECONDS = int(os.environ.get("RUN_DURATION_SECONDS", "7200"))
logger.info(
    f"Starting ingestion to {TABLE} every {INTERVAL}s for {RUN_DURATION_SECONDS}s"
)
_start = time.time()
_total = 0
try:
    while (time.time() - _start) < RUN_DURATION_SECONDS:
        try:
            _total += ingest_once()
        except KeyboardInterrupt:
            break
        except Exception as e:
            logger.error(f"Ingestion error: {e}", exc_info=True)
        time.sleep(INTERVAL)
except Exception as e:
    logger.error(f"Fatal loop error: {e}", exc_info=True)
finally:
    stream.close()
    logger.info(f"Done. Ingested {_total} rows in {time.time() - _start:.0f}s")
