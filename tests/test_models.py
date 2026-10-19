from datetime import UTC, datetime

import pytest

from conftest import SAMPLE_PAYLOADS, encode, envelope
from models import PAYLOAD_MODELS, IdentityMismatch, InvalidMessage, Telemetry, UnknownDeviceType, parse_message

KEY = "site-01-temp-01"


def test_sample_payloads_cover_every_registered_type():
    assert set(SAMPLE_PAYLOADS) == set(PAYLOAD_MODELS)


@pytest.mark.parametrize("device_type", sorted(PAYLOAD_MODELS))
def test_each_device_type_parses(device_type):
    msg = parse_message(encode(envelope(device_type)), KEY)
    assert isinstance(msg, Telemetry)
    assert msg.device_type == device_type
    assert msg.site_id == "site-01"
    assert msg.seq == 42
    assert isinstance(msg.payload, PAYLOAD_MODELS[device_type])
    assert msg.payload.model_dump() == SAMPLE_PAYLOADS[device_type]


def test_timestamp_normalised_to_utc():
    msg = parse_message(encode(envelope(ts="2026-10-19T14:00:00+02:00")), KEY)
    assert msg.ts == datetime(2026, 10, 19, 12, tzinfo=UTC)
    assert msg.ts.utcoffset().total_seconds() == 0


def test_tag_id_normalised_to_upper_case():
    payload = {"tag_id": "30340000000000000000abcd", "rssi": -60, "antenna": 1}
    msg = parse_message(encode(envelope("rfid_reader", payload)), KEY)
    assert msg.payload.tag_id == "30340000000000000000ABCD"


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema_version": 1},
        {"schema_version": ...},
        {"seq": -1},
        {"seq": ...},
        {"ts": "2026-10-19T12:00:00"},  # naive timestamp
        {"ts": "yesterday"},
        {"device_id": "bad/id"},
        {"device_type": "Temp Sensor"},
        {"site_id": ...},
        {"payload": ...},
        {"payload": [1, 2]},
        {"unexpected": 1},
    ],
    ids=lambda o: ",".join(f"{k}={v!r}" for k, v in o.items()),
)
def test_invalid_envelopes_rejected(overrides):
    with pytest.raises(InvalidMessage, match="^envelope:") as info:
        parse_message(encode(envelope(**overrides)), KEY)
    assert info.value.reason == "schema"


@pytest.mark.parametrize(
    "device_type, payload",
    [
        ("temp_sensor", {"temp_c": -18.0}),  # missing field
        ("temp_sensor", {"temp_c": 999, "humidity_pct": 50}),
        ("temp_sensor", {"temp_c": -18.0, "humidity_pct": 50, "extra": 1}),
        ("rfid_reader", {"tag_id": "not-hex!", "rssi": -60, "antenna": 1}),
        ("rfid_reader", {"tag_id": "ABC", "rssi": -60, "antenna": 1}),  # too short, odd length
        ("rfid_reader", {"tag_id": "30340000000000000000ABCD", "rssi": -60, "antenna": 0}),
        ("call_button", {"pressed": "maybe", "battery_pct": 50}),
        ("call_button", {"pressed": True, "battery_pct": 101}),
        ("gateway", {"uptime_s": -1, "connected_devices": 0}),
        ("gateway", {"uptime_s": 1, "connected_devices": 2.5}),
        ("gateway", SAMPLE_PAYLOADS["temp_sensor"]),  # a valid payload, for the wrong type
    ],
)
def test_invalid_payloads_rejected(device_type, payload):
    with pytest.raises(InvalidMessage, match=f"^{device_type} payload:") as info:
        parse_message(encode(envelope(device_type, payload)), KEY)
    assert info.value.reason == "schema"


def test_unknown_device_type_is_a_distinct_failure():
    with pytest.raises(UnknownDeviceType, match="thermostat") as info:
        parse_message(encode(envelope("thermostat", {"setpoint_c": 4})), KEY)
    assert info.value.reason == "unknown_device_type"
    assert isinstance(info.value, InvalidMessage)


def test_not_json_rejected():
    with pytest.raises(InvalidMessage):
        parse_message(b"{not json", KEY)


def test_key_device_mismatch_rejected():
    with pytest.raises(IdentityMismatch, match="does not match") as info:
        parse_message(encode(envelope()), "site-01-temp-02")
    assert info.value.reason == "key_mismatch"


def test_missing_key_rejected():
    with pytest.raises(IdentityMismatch):
        parse_message(encode(envelope()), None)
