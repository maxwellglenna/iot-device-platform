"""Idempotent insert tests. Need a running Postgres (docker compose up); skipped otherwise."""

from datetime import UTC, datetime

from conftest import SAMPLE_PAYLOADS, encode, envelope
from db import insert_telemetry
from models import parse_message


def message(device_id="site-01-temp-01", seq=1, device_type="temp_sensor", **overrides):
    return parse_message(encode(envelope(device_type, device_id=device_id, seq=seq, **overrides)), device_id)


def count(conn, sql="SELECT count(*) FROM telemetry") -> int:
    return conn.execute(sql).fetchone()[0]


def test_first_insert_stores_envelope_and_payload(conn):
    assert insert_telemetry(conn, message()) is True

    row = conn.execute("SELECT device_id, device_type, site_id, schema_version, seq, payload FROM telemetry").fetchone()
    assert row == ("site-01-temp-01", "temp_sensor", "site-01", 2, 1, SAMPLE_PAYLOADS["temp_sensor"])
    device = conn.execute("SELECT device_type, site_id FROM devices WHERE device_id = 'site-01-temp-01'").fetchone()
    assert device == ("temp_sensor", "site-01")


def test_payload_is_queryable_jsonb(conn):
    insert_telemetry(conn, message("site-02-rfid-01", device_type="rfid_reader", site_id="site-02"))
    tag = conn.execute("SELECT payload->>'tag_id' FROM telemetry WHERE device_type = 'rfid_reader'").fetchone()[0]
    assert tag == "30340000000000000000ABCD"


def test_duplicate_dropped_not_errored(conn):
    assert insert_telemetry(conn, message(seq=7)) is True
    assert insert_telemetry(conn, message(seq=7)) is False
    assert count(conn) == 1


def test_duplicate_with_different_payload_keeps_original(conn):
    insert_telemetry(conn, message(seq=7, payload={"temp_c": -18.0, "humidity_pct": 50}))
    assert insert_telemetry(conn, message(seq=7, payload={"temp_c": 99.0, "humidity_pct": 50})) is False
    assert conn.execute("SELECT payload->>'temp_c' FROM telemetry").fetchone()[0] == "-18.0"


def test_same_seq_on_different_devices_both_stored(conn):
    assert insert_telemetry(conn, message("site-01-temp-01", seq=1)) is True
    assert insert_telemetry(conn, message("site-01-temp-02", seq=1)) is True
    assert count(conn) == 2


def test_connection_usable_after_duplicate(conn):
    insert_telemetry(conn, message(seq=1))
    insert_telemetry(conn, message(seq=1))
    assert insert_telemetry(conn, message(seq=2)) is True
    assert count(conn) == 2


def test_device_row_follows_latest_message(conn):
    insert_telemetry(conn, message(seq=1, ts="2026-10-19T12:00:00+00:00"))
    insert_telemetry(conn, message(seq=2, ts="2026-10-19T13:00:00+00:00", site_id="site-02"))
    site, last_seen = conn.execute("SELECT site_id, last_seen FROM devices").fetchone()
    assert site == "site-02"
    assert last_seen == datetime(2026, 10, 19, 13, tzinfo=UTC)
    assert count(conn, "SELECT count(*) FROM devices") == 1
