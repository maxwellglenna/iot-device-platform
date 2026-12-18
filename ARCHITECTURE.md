# Architecture

Reference implementation of a device telemetry platform for facilities: temperature
sensors on refrigeration, RFID readers for inventory, call buttons for assistance requests,
and a gateway per site. Each piece is deliberately small and readable; the point is to show
how the pieces fit, not to be production-scale.

## Target architecture

```mermaid
flowchart LR
    subgraph edge["Devices, per site"]
        dev["temp sensors, RFID readers,<br/>call buttons, gateway<br/>(simulator/publisher.py)"]
    end

    subgraph ingress["Ingress"]
        mq[("Mosquitto<br/>MQTT")]
        br["bridge<br/>MQTT → Kafka"]
    end

    subgraph stream["Streaming"]
        raw[["telemetry.raw<br/>keyed by device_id"]]
        dlq[["telemetry.deadletter"]]
    end

    subgraph proc["Processing"]
        ing["ingest consumer<br/>envelope → typed payload,<br/>idempotent insert"]
        spc["alert rules<br/>SPC-style"]
    end

    subgraph store["Storage"]
        pg[("Postgres<br/>devices, telemetry (JSONB payload), alerts")]
    end

    subgraph serve["Serving"]
        api["API<br/>FastAPI"]
        ui["dashboard<br/>React"]
    end

    subgraph obs["Observability"]
        prom["Prometheus"]
        otel["OpenTelemetry"]
        graf["Grafana"]
    end

    dev -- "devices/{id}/telemetry" --> mq --> br --> raw
    raw --> ing
    ing -- "schema failure,<br/>unknown device_type" --> dlq
    ing --> pg
    raw --> spc --> pg
    pg --> api --> ui
    ing & br & spc & api -.-> prom & otel
    prom & otel --> graf
```

Platform: Docker Compose for local development, Kubernetes on kind, GitHub Actions CI,
Terraform for anything that needs a cloud account.

## Build order

Checked items exist in this repo today.

- [x] Simulated fleet across sites: temperature sensors, RFID readers, call buttons and
      gateways, each with its own cadence (`simulator/`)
- [x] Mosquitto broker and Postgres 16 in `docker-compose.yml`
- [x] Postgres schema: `devices` (type, site, first/last seen) and `telemetry` (envelope
      columns plus JSONB `payload`), unique `(device_id, seq)` (`db/schema.sql`)
- [x] Validation: common v2 envelope, then a per-`device_type` payload model (`ingest/models.py`)
- [x] Idempotent ingest: duplicates dropped and counted, never errored (`ingest/`)
- [x] Kafka: single KRaft broker, no ZooKeeper; topics created by a one-shot `kafka-init` service
- [x] Bridge: MQTT `devices/+/telemetry` → Kafka `telemetry.raw`, keyed by `device_id` (`bridge/`)
- [x] Ingest consumer reads Kafka with consumer group `telemetry-ingest`; schema failures and
      unknown device types go to `telemetry.deadletter` with `reason`, error and source offset headers
- [x] Tests for the envelope and every payload model, the bridge, both dead-letter paths and the
      idempotent insert (`tests/`)
- [x] GitHub Actions CI: ruff lint, and pytest on Python 3.12 and 3.13 against a Postgres 16
      service container, so the Postgres tests run rather than skip (`.github/workflows/ci.yml`)
- [ ] FastAPI API over Postgres: fleet (sites, device counts by type), device (registry row,
      last seen) and telemetry (time-range queries by device, site and type) endpoints
- [ ] React dashboard against that API
- [ ] Observability: Prometheus metrics, Grafana dashboards, OpenTelemetry traces
- [ ] Device registry: today `devices` is filled from whatever reports in; a registry adds
      provisioning, the expected fleet per site, and detection of devices that go quiet
- [ ] SPC-style alert rules over the stream, e.g. a refrigeration temperature drifting out of
      its control limits, a reader that stops seeing tags, a button pressed with no response
- [ ] Kubernetes manifests, run on kind
- [ ] Terraform

## Invariants

These hold now and every later piece must keep them.

- **One envelope, many payloads.** `schema_version`, `device_id`, `device_type`, `site_id`,
  `ts`, `seq` are the same for every device; everything type-specific lives in `payload`.
  Storage keeps `payload` as JSONB, so a new device type is a new pydantic model, not a
  migration.
- **Every message carries `schema_version`.** Consumers reject versions they don't know
  rather than guessing.
- **Unknown device types are rejected, not stored.** A `device_type` with no payload model is
  dead-lettered with `reason: unknown_device_type`, so a rollout of a new type is visible
  instead of silently producing untyped rows.
- **`(device_id, seq)` is the idempotency key.** `seq` is monotonic per device. Transport is
  at-least-once everywhere (MQTT QoS 1, Kafka consumer groups), so redelivery is normal;
  the database, not the transport, decides what is new.
- **Invalid is not the same as duplicate.** A duplicate is dropped silently and counted. A
  message that fails validation is kept (dead-letter topic) so it can be inspected.
- **Identity comes from the transport, and the payload must agree.** The MQTT topic, and
  then the Kafka key, name the device; a message claiming a different `device_id` is invalid.
- **Per-device ordering.** Keying Kafka records by `device_id` keeps one device's messages
  in one partition, so later stream processing (alert rules) sees them in order.

## Known gaps

- Development only: Mosquitto allows anonymous clients, Postgres uses a default password,
  Kafka is plaintext, and everything binds to `127.0.0.1`.
- The bridge acknowledges an MQTT message as soon as it has handed it to the Kafka
  producer's buffer, not when Kafka confirms it. A bridge crash can lose the few messages
  in flight. Tying the MQTT ack to the Kafka delivery report is the fix.
- `devices.site_id` and `device_type` follow the latest message. A device that moves between
  sites is overwritten, not tracked; that history belongs to the registry.
- Postgres row inserts happen one message at a time. Fine for a few dozen devices.
- Kafka storage is ephemeral; `docker compose down` discards topics and consumer offsets.
  Postgres keeps its data, so a restart simply replays nothing.
- No metrics yet. Each process logs its counters periodically.
