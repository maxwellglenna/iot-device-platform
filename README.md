# IoT telemetry pipeline

[![CI](https://github.com/maxwellglenna/iot-device-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/maxwellglenna/iot-device-platform/actions/workflows/ci.yml)

A small, readable telemetry pipeline for a facility device fleet: temperature sensors in refrigeration units, RFID readers doing inventory reads, call buttons for assistance requests, and a gateway per site sending heartbeats. A simulator publishes a mixed fleet across several sites over MQTT. A bridge forwards each message into Kafka, keyed by `device_id` so one device's readings stay in order. An ingest consumer reads Kafka with a consumer group, validates the common envelope and then the per-type payload (pydantic), and writes to Postgres with the payload as JSONB. Ingestion is idempotent: every message carries a per-device monotonic `seq`, `(device_id, seq)` is unique in the database, and redelivered or duplicated messages (MQTT QoS 1 and Kafka consumer groups are both at-least-once) are dropped and counted, not raised as errors. Messages that fail validation, or name a device type the pipeline doesn't know, go to a dead-letter topic instead of being lost.

The planned platform around this pipeline is in [ARCHITECTURE.md](ARCHITECTURE.md).

```mermaid
flowchart LR
    subgraph fleet["simulator/publisher.py: N sites of temp sensors, RFID readers, call buttons, gateways"]
        S1[site-01] & S2[site-02] & Sn[site-NN]
    end
    fleet -- "devices/{device_id}/telemetry<br/>v2 envelope, QoS 1" --> B[(Mosquitto)]
    B -- "devices/+/telemetry" --> BR["bridge/mqtt_to_kafka.py"]
    BR -- "key = device_id" --> RAW[["Kafka<br/>telemetry.raw"]]
    RAW -- "group telemetry-ingest" --> I["ingest/consumer.py<br/>envelope, then per-type payload"]
    I -- "INSERT ... ON CONFLICT<br/>(device_id, seq) DO NOTHING" --> P[(Postgres 16<br/>devices, telemetry + JSONB payload)]
    I -- "schema failure /<br/>unknown device_type" --> DLQ[["Kafka<br/>telemetry.deadletter"]]
```

## Message schema (v2)

Every device sends the same envelope. What is inside `payload` depends on `device_type`.

```json
{
  "schema_version": 2,
  "device_id": "site-01-temp-01",
  "device_type": "temp_sensor",
  "site_id": "site-01",
  "ts": "2026-10-19T12:00:00.000+00:00",
  "seq": 1760875200000,
  "payload": {"temp_c": -18.4, "humidity_pct": 61.0}
}
```

| `device_type` | payload | used for |
|---|---|---|
| `temp_sensor` | `temp_c`, `humidity_pct` | refrigeration monitoring |
| `rfid_reader` | `tag_id` (EPC as hex), `rssi` (dBm), `antenna` | inventory reads |
| `call_button` | `pressed`, `battery_pct` | request / assist buttons |
| `gateway` | `uptime_s`, `connected_devices` | heartbeat |

Validation runs in two steps: the envelope first (unknown fields, naive timestamps, bad ids), then the payload against the model for its `device_type`. A `device_type` with no model is rejected as `unknown_device_type`, which is kept distinct from a schema error. The `device_id` in the message must match the Kafka key, which the bridge takes from the MQTT topic. Adding a device type means adding one pydantic model to `PAYLOAD_MODELS` in [ingest/models.py](ingest/models.py), plus a simulator class if you want fake data for it. The simulator seeds `seq` from wall-clock milliseconds so it keeps increasing across restarts.

A dead-lettered record keeps the original key and bytes and adds headers: `reason` (`schema`, `unknown_device_type` or `key_mismatch`), `error`, `source_topic`, `source_partition`, `source_offset`, plus the `mqtt_topic` header the bridge attached.

## Run it

Needs Docker and Python 3.12+.

```sh
docker compose up -d --wait          # Mosquitto :1883, Kafka :9092, Postgres :5432 (localhost only)

python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

python ingest/consumer.py            # terminal 1: Kafka -> Postgres
python bridge/mqtt_to_kafka.py       # terminal 2: MQTT -> Kafka
python simulator/publisher.py        # terminal 3: fleet -> MQTT
```

`kafka-init` is a one-shot container that creates the two topics and exits; that's expected.

### The simulated fleet

By default there are 3 sites, each with 2 temperature sensors, 1 RFID reader, 2 call buttons and 1 gateway (18 devices). Sensors report every 2 s. Readers emit a burst of 3–10 tag reads every 3–8 s. Buttons press about every 30 s. Gateways heartbeat every 10 s. `SIM_SITE_COUNT` and `SIM_FLEET` (for example `temp_sensor=4,rfid_reader=2,gateway=1`) change the mix.

### Look at it running

```sh
# messages by site and device type
docker compose exec postgres psql -U telemetry -c \
  "SELECT site_id, device_type, count(*) FROM telemetry GROUP BY 1, 2 ORDER BY 1, 2;"

# the fleet, as seen by ingest
docker compose exec postgres psql -U telemetry -c \
  "SELECT device_type, site_id, count(*) AS devices, max(last_seen) FROM devices GROUP BY 1, 2 ORDER BY 1, 2;"

# payload fields are queryable
docker compose exec postgres psql -U telemetry -c \
  "SELECT device_id, payload->>'tag_id' AS tag, count(*) FROM telemetry WHERE device_type = 'rfid_reader' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 5;"

# consumer group lag per partition
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --group telemetry-ingest

# two kinds of bad message; both land in telemetry.deadletter with a `reason` header
docker compose exec mosquitto mosquitto_pub -t devices/site-01-temp-09/telemetry -m '{"schema_version": 2, "seq": "oops"}'
docker compose exec mosquitto mosquitto_pub -t devices/site-01-hvac-01/telemetry -m '{"schema_version": 2, "device_id": "site-01-hvac-01", "device_type": "hvac", "site_id": "site-01", "ts": "2026-10-19T12:00:00+00:00", "seq": 1, "payload": {"setpoint_c": 21}}'
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic telemetry.deadletter --from-beginning \
  --property print.key=true --property print.headers=true --timeout-ms 5000
```

To see duplicate handling, run the simulator with `SIM_DUPLICATE_RATE=0.2`, or restart it with `SIM_SEQ_START=0` so it replays sequence numbers it already sent. The consumer's periodic `stats` log line shows `duplicate` going up while row counts don't.

Configuration is through environment variables (see [.env.example](.env.example)). `docker compose` reads `.env` automatically. The Python scripts read the process environment and default to the same local values. Mosquitto allows anonymous connections, Kafka is plaintext, and everything binds to `127.0.0.1`, so this setup is for local development only.

`db/schema.sql` runs only when the Postgres volume is first created. After changing it, run `docker compose down -v` to recreate the volume. Kafka has no volume: `docker compose down` discards topics and consumer offsets, and `kafka-init` recreates the topics on the next `up`.

## Tests

```sh
pytest
```

| File | Covers | Needs |
|---|---|---|
| `tests/test_models.py` | envelope validation, every payload model, unknown device type, key/device_id match | nothing |
| `tests/test_bridge.py` | topic → key, record shape, unexpected topics skipped | nothing (fake producer) |
| `tests/test_ingestor.py` | inserted / duplicate / dead-letter paths, `reason` and source headers | nothing; one test uses Postgres |
| `tests/test_db.py` | idempotent insert, JSONB payload, devices row, unique `(device_id, seq)` | Postgres from `docker compose up` |

Postgres tests run in a throwaway schema that is dropped afterwards and are skipped if Postgres isn't reachable. To point them at a different database, set `TEST_DATABASE_URL`. No test needs Kafka; the broker is exercised by running the pipeline.
