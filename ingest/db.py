"""Postgres writes for telemetry."""

import psycopg
from psycopg.types.json import Jsonb

from models import Telemetry

UPSERT_DEVICE = """
    INSERT INTO devices (device_id, device_type, site_id, last_seen)
    VALUES (%(device_id)s, %(device_type)s, %(site_id)s, %(ts)s)
    ON CONFLICT (device_id) DO UPDATE SET
        device_type = EXCLUDED.device_type,  -- latest message wins
        site_id     = EXCLUDED.site_id,
        last_seen   = GREATEST(devices.last_seen, EXCLUDED.last_seen)
"""

INSERT_TELEMETRY = """
    INSERT INTO telemetry (device_id, device_type, site_id, schema_version, ts, seq, payload)
    VALUES (%(device_id)s, %(device_type)s, %(site_id)s, %(schema_version)s, %(ts)s, %(seq)s, %(payload)s)
    ON CONFLICT (device_id, seq) DO NOTHING
"""


def insert_telemetry(conn: psycopg.Connection, msg: Telemetry) -> bool:
    """Insert one message. Returns True if stored, False if (device_id, seq) already existed."""
    params = msg.model_dump()
    params["payload"] = Jsonb(params["payload"])  # the validated, normalised payload
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(UPSERT_DEVICE, params)
        cur.execute(INSERT_TELEMETRY, params)
        return cur.rowcount == 1
