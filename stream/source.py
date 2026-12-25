"""A seeded simulation with a real event time and a separate delivery schedule."""
import json
import random
from pathlib import Path

from stream.config import Source

START = 1767225600  # 2026-01-01 00:00:00 UTC
SENSORS = tuple(f"rack-{i:02d}" for i in range(1, 7))
STEP = 5


def scheduled(config: Source):
    rng = random.Random(config.seed)
    n = config.ticks * len(SENSORS)
    # Odd ticks are always good. They advance each sensor's clock predictably.
    eligible = [(tick, sensor) for tick in range(0, config.ticks - 37, 2)
                for sensor in SENSORS]
    rng.shuffle(eligible)
    n_late = (n * config.late_pct + 99) // 100
    n_bad = (n * config.bad_pct + 99) // 100
    # +6 follows the next clean reading. +186 follows 37 clean-clock steps
    # of five seconds, enough to close even a 120 s window with 60 s grace.
    delays = {item: (186 if i % 2 == 0 else 6)
              for i, item in enumerate(eligible[:n_late])}
    broken = set(eligible[n_late:n_late + n_bad])
    assert len(delays) == n_late and len(broken) == n_bad
    rows = []
    for tick in range(config.ticks):
        for index, sensor in enumerate(SENSORS):
            time_s = tick * STEP
            body = {
                "event_id": f"{sensor}-{tick:07d}",
                "sensor_id": sensor,
                "event_time": START + time_s,
                "temperature_c": 19 + index + rng.randint(-2, 3),
            }
            payload = json.dumps(body, separators=(",", ":"))
            if (tick, sensor) in broken:
                if rng.random() < 0.5:
                    payload = payload[:-1]
                else:
                    body["temperature_c"] = "offline"
                    payload = json.dumps(body, separators=(",", ":"))
            rows.append((time_s + delays.get((tick, sensor), 0), sensor, payload))
    for send_at, sensor, payload in sorted(rows):
        yield {"send_at": send_at, "key": sensor, "payload": payload}


def save_replay(path: Path, config: Source) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as fh:
        for row in scheduled(config):
            fh.write(json.dumps(row, separators=(",", ":")) + "\n")
    tmp.replace(path)


def read_replay(path: Path):
    with path.open(encoding="utf-8") as fh:
        for number, line in enumerate(fh, 1):
            yield number, json.loads(line)
