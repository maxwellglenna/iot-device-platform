"""Ingest consumer: valid, duplicate and both dead-letter paths, without a Kafka broker."""

from functools import partial

from conftest import FakeRecord, encode, envelope
from consumer import Ingestor
from db import insert_telemetry

KEY = b"site-01-temp-01"


def record(value: bytes | None = None, key: bytes | None = KEY, **kw) -> FakeRecord:
    return FakeRecord(key, encode(envelope()) if value is None else value, **kw)


def headers_of(sent: dict) -> dict[str, bytes]:
    return dict(sent["headers"])


def test_valid_record_inserted(fake_producer):
    stored = []
    ingestor = Ingestor(insert=lambda msg: stored.append(msg) or True, producer=fake_producer)

    assert ingestor.handle(record()) == "inserted"

    assert [(m.device_type, m.seq) for m in stored] == [("temp_sensor", 42)]
    assert fake_producer.sent == []
    assert ingestor.stats == {"received": 1, "inserted": 1}


def test_duplicate_counted(fake_producer):
    ingestor = Ingestor(insert=lambda msg: False, producer=fake_producer)
    assert ingestor.handle(record()) == "duplicate"
    assert ingestor.stats == {"received": 1, "duplicate": 1}
    assert fake_producer.sent == []


def test_schema_failure_goes_to_dead_letter_topic(fake_producer):
    inserts = []
    ingestor = Ingestor(insert=inserts.append, producer=fake_producer, dlq_topic="telemetry.deadletter")
    bad = record(value=encode(envelope(payload={"temp_c": "cold"})), _partition=2, _offset=17)

    assert ingestor.handle(bad) == "invalid"

    assert inserts == []
    assert len(fake_producer.sent) == 1
    sent = fake_producer.sent[0]
    assert sent["topic"] == "telemetry.deadletter"
    assert sent["key"] == KEY
    assert sent["value"] == bad.value()  # original bytes, untouched
    h = headers_of(sent)
    assert h["mqtt_topic"] == b"devices/site-01-temp-01/telemetry"  # original headers kept
    assert h["reason"] == b"schema"
    assert h["error"].startswith(b"temp_sensor payload:")
    assert h["source_topic"] == b"telemetry.raw"
    assert h["source_partition"] == b"2"
    assert h["source_offset"] == b"17"
    assert fake_producer.flushes == 1  # delivered before the offset is stored
    assert ingestor.stats == {"received": 1, "invalid": 1, "invalid.schema": 1}


def test_unknown_device_type_goes_to_dead_letter_topic(fake_producer):
    inserts = []
    ingestor = Ingestor(insert=inserts.append, producer=fake_producer)
    bad = record(value=encode(envelope("thermostat", {"setpoint_c": 4.0})))

    assert ingestor.handle(bad) == "invalid"

    assert inserts == []
    h = headers_of(fake_producer.sent[0])
    assert h["reason"] == b"unknown_device_type"
    assert b"thermostat" in h["error"]
    assert fake_producer.sent[0]["value"] == bad.value()
    assert ingestor.stats == {"received": 1, "invalid": 1, "invalid.unknown_device_type": 1}


def test_key_mismatch_goes_to_dead_letter_topic(fake_producer):
    ingestor = Ingestor(insert=lambda msg: True, producer=fake_producer)
    assert ingestor.handle(record(key=b"site-01-temp-99")) == "invalid"
    assert headers_of(fake_producer.sent[0])["reason"] == b"key_mismatch"


def test_not_json_goes_to_dead_letter_topic(fake_producer):
    ingestor = Ingestor(insert=lambda msg: True, producer=fake_producer)
    assert ingestor.handle(record(value=b"\xff\xfe garbage")) == "invalid"
    assert fake_producer.sent[0]["value"] == b"\xff\xfe garbage"


def test_redelivery_through_real_insert_is_idempotent(conn, fake_producer):
    """Same Kafka record delivered twice (e.g. after a crash before commit) stores one row."""
    ingestor = Ingestor(insert=partial(insert_telemetry, conn), producer=fake_producer)

    assert ingestor.handle(record(_offset=5)) == "inserted"
    assert ingestor.handle(record(_offset=5)) == "duplicate"

    assert conn.execute("SELECT count(*) FROM telemetry").fetchone()[0] == 1
    assert ingestor.stats == {"received": 2, "inserted": 1, "duplicate": 1}
