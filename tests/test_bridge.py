import pytest

from mqtt_to_kafka import Bridge, device_id_from_topic


@pytest.mark.parametrize(
    "topic, expected",
    [
        ("devices/sim-001/telemetry", "sim-001"),
        ("devices/x/telemetry", "x"),
        ("devices//telemetry", None),
        ("devices/sim-001/status", None),
        ("other/sim-001/telemetry", None),
        ("devices/sim-001/telemetry/extra", None),
    ],
)
def test_device_id_from_topic(topic, expected):
    assert device_id_from_topic(topic) == expected


def test_forward_keys_record_by_device_id(fake_producer):
    bridge = Bridge(fake_producer, kafka_topic="telemetry.raw")
    payload = b'{"device_id": "sim-001", "seq": 1}'

    assert bridge.forward("devices/sim-001/telemetry", payload) is True

    assert fake_producer.sent == [
        {
            "topic": "telemetry.raw",
            "key": "sim-001",
            "value": payload,
            "headers": [("mqtt_topic", b"devices/sim-001/telemetry")],
        }
    ]
    assert bridge.stats == {"forwarded": 1, "delivered": 1}


def test_forward_does_not_inspect_payload(fake_producer):
    """Validation is the consumer's job; the bridge forwards anything on a well-formed topic."""
    bridge = Bridge(fake_producer)
    assert bridge.forward("devices/sim-001/telemetry", b"not json at all") is True
    assert fake_producer.sent[0]["value"] == b"not json at all"


def test_unexpected_topic_skipped(fake_producer):
    bridge = Bridge(fake_producer)
    assert bridge.forward("devices//telemetry", b"{}") is False
    assert fake_producer.sent == []
    assert bridge.stats == {"skipped": 1}
