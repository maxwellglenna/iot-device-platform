import json
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import psycopg
import pytest

DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    os.environ.get("DATABASE_URL", "postgresql://telemetry:telemetry@127.0.0.1:5432/telemetry"),
)
SCHEMA_SQL = (Path(__file__).parents[1] / "db" / "schema.sql").read_text()

# One valid payload per device_type. test_models checks this covers every registered type.
SAMPLE_PAYLOADS = {
    "temp_sensor": {"temp_c": -18.4, "humidity_pct": 61.0},
    "rfid_reader": {"tag_id": "30340000000000000000ABCD", "rssi": -58.5, "antenna": 2},
    "call_button": {"pressed": True, "battery_pct": 87.0},
    "gateway": {"uptime_s": 86400, "connected_devices": 5},
}


def envelope(device_type: str = "temp_sensor", payload: dict | None = None, **overrides) -> dict:
    """A valid v2 message as a dict. Override any envelope field; set one to ... to drop it."""
    msg = {
        "schema_version": 2,
        "device_id": "site-01-temp-01",
        "device_type": device_type,
        "site_id": "site-01",
        "ts": "2026-10-19T12:00:00+00:00",
        "seq": 42,
        "payload": SAMPLE_PAYLOADS.get(device_type, {}) if payload is None else payload,
    }
    msg.update(overrides)
    return {k: v for k, v in msg.items() if v is not ...}


def encode(msg: dict) -> bytes:
    return json.dumps(msg).encode()


@pytest.fixture(scope="session")
def pg_available():
    try:
        psycopg.connect(DATABASE_URL, connect_timeout=3).close()
    except psycopg.OperationalError as e:
        if os.environ.get("REQUIRE_POSTGRES") == "1":  # set in CI
            pytest.fail(f"Postgres not reachable and REQUIRE_POSTGRES=1: {e}")
        pytest.skip(f"Postgres not reachable: {e}")


@pytest.fixture
def conn(pg_available):
    """Connection whose search_path points at a throwaway schema built from db/schema.sql."""
    conn = psycopg.connect(DATABASE_URL, autocommit=True)
    schema = f"test_{uuid.uuid4().hex[:12]}"
    conn.execute(f'CREATE SCHEMA "{schema}"')
    conn.execute(f'SET search_path TO "{schema}"')
    conn.execute(SCHEMA_SQL)
    try:
        yield conn
    finally:
        conn.execute(f'DROP SCHEMA "{schema}" CASCADE')
        conn.close()


class FakeProducer:
    """Records produce() calls; the subset of confluent_kafka.Producer the code uses."""

    def __init__(self):
        self.sent: list[dict] = []
        self.flushes = 0

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers})
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        self.flushes += 1
        return 0


@dataclass
class FakeRecord:
    """The subset of confluent_kafka.Message the Ingestor reads."""

    _key: bytes | None
    _value: bytes
    _topic: str = "telemetry.raw"
    _partition: int = 0
    _offset: int = 0
    _headers: list = field(default_factory=lambda: [("mqtt_topic", b"devices/site-01-temp-01/telemetry")])

    def key(self):
        return self._key

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def headers(self):
        return self._headers


@pytest.fixture
def fake_producer():
    return FakeProducer()
