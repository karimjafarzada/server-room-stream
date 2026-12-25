"""Validation is intentionally independent of the broker and database clients."""
import json
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class Reading:
    event_id: str
    sensor_id: str
    event_time: int
    temperature_c: int


class Invalid(ValueError):
    pass


def _unique_keys(pairs):
    values = dict(pairs)
    if len(values) != len(pairs):
        raise Invalid("duplicate JSON field")
    return values


def parse(raw: bytes | None, key: bytes | None) -> Reading:
    if not raw:
        raise Invalid("empty payload")
    if len(raw) > 4096:
        raise Invalid("payload exceeds 4096 bytes")
    try:
        obj = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_keys)
    except Invalid:
        raise
    except (ValueError, RecursionError) as exc:
        raise Invalid("invalid UTF-8 or JSON") from exc
    if not isinstance(obj, dict) or obj.keys() != Reading.__annotations__.keys():
        raise Invalid("expected exactly the four reading fields")
    for name in ("sensor_id", "event_id"):
        value = obj[name]
        if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", value):
            raise Invalid(f"invalid {name}")
    if key != obj["sensor_id"].encode("ascii"):
        raise Invalid("Kafka key differs from sensor_id")
    timestamp = obj["event_time"]
    if type(timestamp) is not int or not 946684800 <= timestamp < 4102444800:
        raise Invalid("event_time must be Unix seconds from 2000 to 2099")
    degrees = obj["temperature_c"]
    if type(degrees) is not int or not -40 <= degrees <= 125:
        raise Invalid("temperature_c must be an integer from -40 to 125")
    return Reading(**obj)
