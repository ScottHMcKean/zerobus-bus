"""Integration test: raw STM GTFS-RT API access using Databricks SDK for secrets.

Verifies:
  1. Secret retrieval from Databricks (scope=shm, key=stm-api-key) via WorkspaceClient
  2. HTTP connectivity to the STM GTFS-RT endpoints
  3. Protobuf deserialization of the GTFS-RT feed
"""

import base64

import pytest
import requests
from databricks.sdk import WorkspaceClient
from google.transit import gtfs_realtime_pb2

VP_ENDPOINT = "https://api.stm.info/pub/od/gtfs-rt/ic/v2/vehiclePositions"
TU_ENDPOINT = "https://api.stm.info/pub/od/gtfs-rt/ic/v2/tripUpdates"

SECRET_SCOPE = "shm"
SECRET_KEY = "stm-api-key"


@pytest.fixture(scope="module")
def api_key() -> str:
    """Retrieve the STM API key from Databricks secrets via the workspace client."""
    ws = WorkspaceClient()
    resp = ws.secrets.get_secret(scope=SECRET_SCOPE, key=SECRET_KEY)
    raw = resp.value
    # SDK returns a base64-encoded string
    decoded = base64.b64decode(raw).decode("utf-8").strip()
    assert len(decoded) > 0, "Secret value is empty after decoding"
    return decoded


def fetch_feed(endpoint: str, api_key: str, timeout: int = 15) -> requests.Response:
    """Fetch raw response from a GTFS-RT endpoint (does not raise)."""
    return requests.get(endpoint, headers={"apikey": api_key}, timeout=timeout)


def parse_feed(raw: bytes) -> gtfs_realtime_pb2.FeedMessage:
    """Parse raw protobuf bytes into a FeedMessage."""
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(raw)
    return feed


def test_secret_retrieval():
    """Verify that the API key can be retrieved from Databricks secrets."""
    ws = WorkspaceClient()
    resp = ws.secrets.get_secret(scope=SECRET_SCOPE, key=SECRET_KEY)
    raw = resp.value
    assert raw is not None, "Secret value is None"
    decoded = base64.b64decode(raw).decode("utf-8").strip()
    assert len(decoded) > 0, "Secret value is empty after decoding"
    print(f"\n  Secret retrieved: {len(decoded)} chars, starts with {decoded[:8]}...")


def test_vehicle_positions(api_key):
    resp = fetch_feed(VP_ENDPOINT, api_key)

    if not resp.ok:
        pytest.fail(
            f"Vehicle positions endpoint returned HTTP {resp.status_code}: "
            f"{resp.text[:200]}"
        )

    raw = resp.content
    assert len(raw) > 0, "Empty response body"

    feed = parse_feed(raw)
    print(f"\n--- Vehicle Positions ---")
    print(f"  GTFS-RT version : {feed.header.gtfs_realtime_version}")
    print(f"  Timestamp       : {feed.header.timestamp}")
    print(f"  Entity count    : {len(feed.entity)}")
    print(f"  Raw bytes       : {len(raw)}")

    assert len(feed.entity) > 0, "No entities in vehicle positions feed"

    first = feed.entity[0]
    print(f"  First entity ID : {first.id}")
    if first.HasField("vehicle") and first.vehicle.HasField("position"):
        vp = first.vehicle
        print(f"  First lat/lon   : {vp.position.latitude}, {vp.position.longitude}")


def test_trip_updates(api_key):
    resp = fetch_feed(TU_ENDPOINT, api_key)

    if not resp.ok:
        pytest.fail(
            f"Trip updates endpoint returned HTTP {resp.status_code}: "
            f"{resp.text[:200]}"
        )

    raw = resp.content
    assert len(raw) > 0, "Empty response body"

    feed = parse_feed(raw)
    print(f"\n--- Trip Updates ---")
    print(f"  GTFS-RT version : {feed.header.gtfs_realtime_version}")
    print(f"  Timestamp       : {feed.header.timestamp}")
    print(f"  Entity count    : {len(feed.entity)}")
    print(f"  Raw bytes       : {len(raw)}")

    assert len(feed.entity) > 0, "No entities in trip updates feed"

    first = feed.entity[0]
    print(f"  First entity ID : {first.id}")
    if first.HasField("trip_update") and first.trip_update.HasField("trip"):
        tu = first.trip_update
        print(f"  First trip ID   : {tu.trip.trip_id}")
        print(f"  First route ID  : {tu.trip.route_id}")
        print(f"  Stop time count : {len(tu.stop_time_update)}")
