"""Consume telemetry from Kafka and store it in Postgres, idempotently.

Messages that fail validation, or name a device_type the pipeline doesn't know, go to the
dead-letter topic with a `reason` header. Duplicates are dropped and counted. Offsets are
committed only after a record has been stored or dead-lettered, so a crash means
redelivery, which the idempotent insert absorbs.
"""

import logging
import os
import signal
from collections import Counter
from functools import partial

import psycopg
from confluent_kafka import Consumer, KafkaException, Producer

from db import insert_telemetry
from models import InvalidMessage, parse_message

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
RAW_TOPIC = os.environ.get("KAFKA_RAW_TOPIC", "telemetry.raw")
DLQ_TOPIC = os.environ.get("KAFKA_DLQ_TOPIC", "telemetry.deadletter")
GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "telemetry-ingest")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://telemetry:telemetry@127.0.0.1:5432/telemetry")
STATS_EVERY = int(os.environ.get("INGEST_STATS_EVERY", "50"))

log = logging.getLogger("ingest")


class Ingestor:
    """Processes one Kafka record at a time.

    `insert(msg)` returns True if the row was stored, False if it was a duplicate.
    `producer` is used only for the dead-letter topic.
    """

    def __init__(self, insert, producer, dlq_topic: str = DLQ_TOPIC):
        self.insert = insert
        self.producer = producer
        self.dlq_topic = dlq_topic
        self.stats: Counter[str] = Counter()

    def handle(self, record) -> str:
        """Returns "inserted", "duplicate" or "invalid"."""
        self.stats["received"] += 1
        key = record.key()
        try:
            msg = parse_message(record.value(), key.decode() if key is not None else None)
        except InvalidMessage as e:
            self.dead_letter(record, e)
            return "invalid"
        outcome = "inserted" if self.insert(msg) else "duplicate"
        self.stats[outcome] += 1
        return outcome

    def dead_letter(self, record, error: InvalidMessage) -> None:
        self.stats["invalid"] += 1
        self.stats[f"invalid.{error.reason}"] += 1
        headers = list(record.headers() or []) + [
            ("reason", error.reason.encode()),
            ("error", str(error).encode()),
            ("source_topic", record.topic().encode()),
            ("source_partition", str(record.partition()).encode()),
            ("source_offset", str(record.offset()).encode()),
        ]
        self.producer.produce(self.dlq_topic, key=record.key(), value=record.value(), headers=headers)
        self.producer.flush()  # the offset is committed after this; don't lose the bad message
        log.warning(
            "dead-lettered %s[%d]@%d (%s): %s", record.topic(), record.partition(), record.offset(), error.reason, error
        )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    conn = psycopg.connect(DATABASE_URL, autocommit=True)
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True})
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            # Offsets are auto-committed, but only the ones we store explicitly after
            # a record has been written or dead-lettered (at-least-once).
            "enable.auto.offset.store": False,
        }
    )
    ingestor = Ingestor(partial(insert_telemetry, conn), producer)
    consumer.subscribe([RAW_TOPIC])
    log.info("group %s consuming %s from %s", GROUP_ID, RAW_TOPIC, KAFKA_BOOTSTRAP)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    try:
        while running:
            record = consumer.poll(1.0)
            if record is None:
                continue
            if record.error():
                raise KafkaException(record.error())
            ingestor.handle(record)
            consumer.store_offsets(record)
            if ingestor.stats["received"] % STATS_EVERY == 0:
                log.info("stats %s", dict(ingestor.stats))
    finally:
        log.info("final stats %s", dict(ingestor.stats))
        consumer.close()  # commits stored offsets and leaves the group
        producer.flush(10)
        conn.close()


if __name__ == "__main__":
    main()
