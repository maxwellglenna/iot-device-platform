"""Simulate a mixed fleet of facility devices publishing telemetry over MQTT.

Every site gets the same mix of devices (SIM_FLEET). Each device type has its own cadence:
temperature sensors report steadily, RFID readers emit bursts of tag reads, call buttons
fire rarely, gateways send a heartbeat. Every message is a v2 envelope with a per-type
payload, and seq is monotonic per device.
"""

import json
import logging
import os
import random
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import ClassVar

import paho.mqtt.client as mqtt

MQTT_HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
SITE_COUNT = int(os.environ.get("SIM_SITE_COUNT", "3"))
FLEET = os.environ.get("SIM_FLEET", "temp_sensor=2,rfid_reader=1,call_button=2,gateway=1")  # per site
TICK_S = float(os.environ.get("SIM_TICK_S", "0.5"))
# Fraction of messages re-sent verbatim, to exercise idempotent ingest.
DUPLICATE_RATE = float(os.environ.get("SIM_DUPLICATE_RATE", "0"))
# First seq for every device. Defaults to wall-clock ms so restarts keep seq increasing;
# set to 0 to deliberately replay seq numbers (e.g. to test idempotent ingest).
SEQ_START = os.environ.get("SIM_SEQ_START")

SCHEMA_VERSION = 2

log = logging.getLogger("simulator")


@dataclass
class Device:
    device_type: ClassVar[str]
    short: ClassVar[str]  # used in device ids
    device_id: str
    site_id: str
    seq: int
    due_at: float = 0.0  # monotonic time of the next emission

    def emit(self, now: float) -> list[dict]:
        """Payloads to publish now. Implementations must advance due_at."""
        raise NotImplementedError

    def envelope(self, payload: dict) -> dict:
        self.seq += 1
        return {
            "schema_version": SCHEMA_VERSION,
            "device_id": self.device_id,
            "device_type": self.device_type,
            "site_id": self.site_id,
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "seq": self.seq,
            "payload": payload,
        }


@dataclass
class TempSensor(Device):
    """Refrigeration monitoring: one reading every 2 s, slow random walk. Half are freezers."""

    device_type: ClassVar[str] = "temp_sensor"
    short: ClassVar[str] = "temp"
    interval_s: ClassVar[float] = 2.0
    temp_c: float = field(default_factory=lambda: random.choice([random.uniform(-22, -16), random.uniform(1, 5)]))
    humidity_pct: float = field(default_factory=lambda: random.uniform(40, 70))

    def emit(self, now):
        self.due_at = now + self.interval_s
        self.temp_c += random.uniform(-0.2, 0.2)
        self.humidity_pct = min(100.0, max(0.0, self.humidity_pct + random.uniform(-0.5, 0.5)))
        return [{"temp_c": round(self.temp_c, 2), "humidity_pct": round(self.humidity_pct, 1)}]


@dataclass
class RfidReader(Device):
    """Inventory reads: a burst of 3-10 tag reads every 3-8 s, from the tags near this reader."""

    device_type: ClassVar[str] = "rfid_reader"
    short: ClassVar[str] = "rfid"
    tags: list[str] = field(default_factory=lambda: [f"{random.getrandbits(96):024X}" for _ in range(20)])

    def emit(self, now):
        self.due_at = now + random.uniform(3, 8)
        return [
            {
                "tag_id": random.choice(self.tags),
                "rssi": round(random.uniform(-75, -40), 1),
                "antenna": random.randint(1, 4),
            }
            for _ in range(random.randint(3, 10))
        ]


@dataclass
class CallButton(Device):
    """Assistance requests: a press every ~30 s on average; battery_pct drains a little per press."""

    device_type: ClassVar[str] = "call_button"
    short: ClassVar[str] = "btn"
    mean_interval_s: ClassVar[float] = 30.0
    battery_pct: float = field(default_factory=lambda: random.uniform(40, 100))

    def emit(self, now):
        self.due_at = now + random.expovariate(1 / self.mean_interval_s)
        self.battery_pct = max(0.0, self.battery_pct - 0.05)
        return [{"pressed": True, "battery_pct": round(self.battery_pct, 1)}]


@dataclass
class Gateway(Device):
    """Heartbeat every 10 s with uptime and how many site devices are attached."""

    device_type: ClassVar[str] = "gateway"
    short: ClassVar[str] = "gw"
    interval_s: ClassVar[float] = 10.0
    peers: int = 0
    booted_at: float = field(default_factory=lambda: time.monotonic() - random.uniform(0, 30 * 86400))

    def emit(self, now):
        self.due_at = now + self.interval_s
        return [
            {"uptime_s": int(now - self.booted_at), "connected_devices": max(0, self.peers - random.choice([0, 0, 1]))}
        ]


DEVICE_TYPES: dict[str, type[Device]] = {cls.device_type: cls for cls in (TempSensor, RfidReader, CallButton, Gateway)}


def parse_fleet(spec: str) -> dict[str, int]:
    """'temp_sensor=2,rfid_reader=1' -> {'temp_sensor': 2, 'rfid_reader': 1}"""
    fleet = {}
    for item in spec.split(","):
        name, _, count = item.strip().partition("=")
        if name not in DEVICE_TYPES:
            raise SystemExit(f"SIM_FLEET: unknown device type {name!r}; known: {sorted(DEVICE_TYPES)}")
        fleet[name] = int(count or 1)
    return fleet


def build_fleet(site_count: int, fleet: dict[str, int], seq_start: int) -> list[Device]:
    devices: list[Device] = []
    per_site = sum(fleet.values())
    for s in range(1, site_count + 1):
        site_id = f"site-{s:02d}"
        for device_type, count in fleet.items():
            cls = DEVICE_TYPES[device_type]
            for n in range(1, count + 1):
                # envelope() increments before use, so the first published seq is seq_start.
                dev = cls(device_id=f"{site_id}-{cls.short}-{n:02d}", site_id=site_id, seq=seq_start - 1)
                if isinstance(dev, Gateway):
                    dev.peers = per_site - 1
                dev.due_at = time.monotonic() + random.uniform(0, 2)  # stagger the start
                devices.append(dev)
    return devices


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    seq_start = int(SEQ_START) if SEQ_START is not None else time.time_ns() // 1_000_000
    devices = build_fleet(SITE_COUNT, parse_fleet(FLEET), seq_start)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="fleet-simulator")
    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()
    log.info(
        "%d devices across %d sites %s -> mqtt://%s:%d, seq from %d",
        len(devices),
        SITE_COUNT,
        dict(Counter(d.device_type for d in devices)),
        MQTT_HOST,
        MQTT_PORT,
        seq_start,
    )

    published: Counter[str] = Counter()
    last_report = time.monotonic()
    try:
        while True:
            now = time.monotonic()
            for dev in devices:
                if now < dev.due_at:
                    continue
                for payload in dev.emit(now):
                    topic = f"devices/{dev.device_id}/telemetry"
                    body = json.dumps(dev.envelope(payload))
                    client.publish(topic, body, qos=1)
                    if random.random() < DUPLICATE_RATE:
                        client.publish(topic, body, qos=1)
                    published[dev.device_type] += 1
            if now - last_report >= 5:
                log.info("published %s (total %d)", dict(published), sum(published.values()))
                last_report = now
            time.sleep(TICK_S)
    except KeyboardInterrupt:
        pass
    finally:
        client.loop_stop()
        client.disconnect()
        log.info("final published %s", dict(published))


if __name__ == "__main__":
    main()
