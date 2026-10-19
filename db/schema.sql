-- Telemetry pipeline schema. Safe to run more than once.

CREATE TABLE IF NOT EXISTS devices (
    device_id   text PRIMARY KEY,
    device_type text NOT NULL,
    site_id     text NOT NULL,
    first_seen  timestamptz NOT NULL DEFAULT now(),
    last_seen   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS telemetry (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id       text NOT NULL REFERENCES devices (device_id),
    device_type     text NOT NULL,
    site_id         text NOT NULL,
    schema_version  smallint NOT NULL,
    ts              timestamptz NOT NULL,
    seq             bigint NOT NULL,
    -- Per-device_type fields, already validated against that type's model.
    payload         jsonb NOT NULL,
    received_at     timestamptz NOT NULL DEFAULT now(),
    -- Idempotency key: a device never reuses a sequence number.
    CONSTRAINT telemetry_device_seq_key UNIQUE (device_id, seq)
);

CREATE INDEX IF NOT EXISTS telemetry_device_ts_idx ON telemetry (device_id, ts);
CREATE INDEX IF NOT EXISTS telemetry_site_type_ts_idx ON telemetry (site_id, device_type, ts);
