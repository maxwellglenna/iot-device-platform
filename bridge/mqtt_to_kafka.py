"""Forward MQTT telemetry into Kafka, keyed by device_id.

The bridge does not parse or validate payloads; that is the ingest consumer's job.
It only needs the topic to know which device a message belongs to.
"""

import logging
import os
from collections import Counter

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_TOPIC = "devices/+/telemetry"
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
RAW_TOPIC = os.environ.get("KAFKA_RAW_TOPIC", "telemetry.raw")
STATS_EVERY = int(os.environ.get("BRIDGE_STATS_EVERY", "50"))

log = logging.getLogger("bridge")


def device_id_from_topic(topic: str) -> str | None:
    """devices/{device_id}/telemetry -> device_id, or None if the topic has another shape."""
    parts = topic.split("/")
    if len(parts) == 3 and parts[0] == "devices" and parts[2] == "telemetry" and parts[1]:
        return parts[1]
    return None


class Bridge:
    """Turns one MQTT message into one Kafka record. `producer` only needs produce() and poll()."""

    def __init__(self, producer, kafka_topic: str = RAW_TOPIC):
        self.producer = producer
        self.kafka_topic = kafka_topic
        self.stats: Counter[str] = Counter()

    def forward(self, mqtt_topic: str, payload: bytes) -> bool:
        device_id = device_id_from_topic(mqtt_topic)
        if device_id is None:
            self.stats["skipped"] += 1
            log.warning("skipped message on unexpected topic %r", mqtt_topic)
            return False
        self.producer.produce(
            self.kafka_topic,
            key=device_id,
            value=payload,
            headers=[("mqtt_topic", mqtt_topic.encode())],
            on_delivery=self._delivered,
        )
        self.producer.poll(0)  # serve delivery callbacks without blocking
        self.stats["forwarded"] += 1
        return True

    def _delivered(self, err, record) -> None:
        if err is None:
            self.stats["delivered"] += 1
        else:
            self.stats["failed"] += 1
            log.error("delivery failed for key=%s: %s", record.key(), err)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # Idempotent producer: broker-side retries can't create duplicate records.
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True})
    bridge = Bridge(producer)

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.error("MQTT connect failed: %s", reason_code)
            return
        log.info("mqtt://%s:%d %s -> kafka %s %s", MQTT_HOST, MQTT_PORT, MQTT_TOPIC, KAFKA_BOOTSTRAP, RAW_TOPIC)
        client.subscribe(MQTT_TOPIC, qos=1)

    def on_message(client, userdata, message):
        bridge.forward(message.topic, message.payload)
        if bridge.stats["forwarded"] % STATS_EVERY == 0:
            log.info("stats %s", dict(bridge.stats))

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="telemetry-bridge")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT)
    try:
        client.loop_forever()
    except KeyboardInterrupt:
        client.disconnect()
    finally:
        producer.flush(10)
        log.info("final stats %s", dict(bridge.stats))


if __name__ == "__main__":
    main()
