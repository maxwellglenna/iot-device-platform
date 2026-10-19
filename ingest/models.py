"""Telemetry envelope (v2) and the per-device-type payload schemas.

Every device sends the same envelope. What is inside `payload` depends on `device_type`,
and each type has its own pydantic model. Adding a device type means adding a model to
PAYLOAD_MODELS; the envelope, storage and pipeline don't change.
"""

from datetime import UTC, datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, field_validator

SCHEMA_VERSION = 2


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


# --- payloads, one model per device_type -------------------------------------------------


class TempSensorPayload(Strict):
    """Refrigeration monitoring."""

    temp_c: float = Field(ge=-60, le=150)
    humidity_pct: float = Field(ge=0, le=100)


class RfidReaderPayload(Strict):
    """One inventory tag read."""

    tag_id: str = Field(pattern=r"^(?:[0-9A-Fa-f]{2}){8,32}$")  # EPC as hex, 64-256 bits
    rssi: float = Field(ge=-120, le=0)  # dBm
    antenna: int = Field(ge=1, le=32)

    @field_validator("tag_id")
    @classmethod
    def normalise_hex(cls, v: str) -> str:
        return v.upper()


class CallButtonPayload(Strict):
    """Request / assist button."""

    pressed: bool
    battery_pct: float = Field(ge=0, le=100)


class GatewayPayload(Strict):
    """Heartbeat."""

    uptime_s: int = Field(ge=0)
    connected_devices: int = Field(ge=0)


PAYLOAD_MODELS: dict[str, type[Strict]] = {
    "temp_sensor": TempSensorPayload,
    "rfid_reader": RfidReaderPayload,
    "call_button": CallButtonPayload,
    "gateway": GatewayPayload,
}


# --- envelope -------------------------------------------------------------------------------

_ID = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")


class Envelope(Strict):
    """What every device sends, whatever its type. `payload` is validated in a second step."""

    schema_version: Literal[2]
    device_id: str = _ID
    device_type: str = Field(pattern=r"^[a-z][a-z0-9_]{0,31}$")
    site_id: str = _ID
    ts: AwareDatetime
    seq: int = Field(ge=0, lt=2**63)
    payload: dict

    @field_validator("ts")
    @classmethod
    def to_utc(cls, v: datetime) -> datetime:
        return v.astimezone(UTC)


class Telemetry(Envelope):
    """A fully validated message: the envelope with `payload` parsed by its type's model."""

    payload: TempSensorPayload | RfidReaderPayload | CallButtonPayload | GatewayPayload


# --- validation -----------------------------------------------------------------------------


class InvalidMessage(ValueError):
    """Message rejected. `reason` is a short tag that ends up on the dead-letter record."""

    reason = "schema"


class UnknownDeviceType(InvalidMessage):
    reason = "unknown_device_type"


class IdentityMismatch(InvalidMessage):
    reason = "key_mismatch"


def _describe(e: ValidationError) -> str:
    first = e.errors()[0]
    loc = ".".join(str(p) for p in first["loc"]) or "<root>"
    return f"{e.error_count()} issue(s), first: {loc}: {first['msg']}"


def parse_message(payload: bytes, claimed_device_id: str | None) -> Telemetry:
    """Validate raw bytes into a Telemetry. Raises a subclass of InvalidMessage on any problem.

    `claimed_device_id` is the identity the transport attached to the message (the MQTT
    topic segment, or the Kafka record key). The payload must not claim to be another device.
    """
    try:
        env = Envelope.model_validate_json(payload)
    except ValidationError as e:
        raise InvalidMessage(f"envelope: {_describe(e)}") from e
    if claimed_device_id != env.device_id:
        raise IdentityMismatch(f"key {claimed_device_id!r} does not match device_id {env.device_id!r}")
    model = PAYLOAD_MODELS.get(env.device_type)
    if model is None:
        raise UnknownDeviceType(f"unknown device_type {env.device_type!r}; known: {sorted(PAYLOAD_MODELS)}")
    try:
        typed = model.model_validate(env.payload)
    except ValidationError as e:
        raise InvalidMessage(f"{env.device_type} payload: {_describe(e)}") from e
    return Telemetry(**(env.model_dump() | {"payload": typed}))
