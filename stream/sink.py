"""Transaction body. The caller starts and commits one transaction per batch."""
from dataclasses import dataclass

from stream.events import Invalid, parse
from stream.windows import Policy, Windows


@dataclass(frozen=True)
class Record:
    source_ref: str
    key: bytes | None
    value: bytes | None


def check_profile(cur, profile: str) -> None:
    cur.execute("INSERT INTO pipeline_meta (singleton, profile) VALUES (1, %s) "
                "ON CONFLICT (singleton) DO NOTHING", (profile,))
    cur.execute("SELECT profile FROM pipeline_meta WHERE singleton = 1")
    if cur.fetchone()[0] != profile:
        raise ValueError("Configuration changed. Use a new Compose project name (-p) for new data.")


def store_batch(cur, messages: list[Record], policy: Policy) -> None:
    # Serialize the load, merge and replacement of state even across a rebalance.
    cur.execute("SELECT profile FROM pipeline_meta WHERE singleton = 1 FOR UPDATE")
    if cur.fetchone() is None:
        raise RuntimeError("missing pipeline profile")
    cur.execute("SELECT sensor_id, max_seen FROM sensor_clock")
    clocks = dict(cur.fetchall())
    windows = Windows(policy, clocks)
    valid, dead, late = {}, [], []

    for msg in messages:
        try:
            event = parse(msg.value, msg.key)
        except Invalid as error:
            dead.append((msg.source_ref, msg.key, msg.value, str(error)))
        else:
            # Dict preserves the first arrival order, including within a partition.
            valid.setdefault(event.event_id, event)

    if valid:
        keys = ", ".join(["%s"] * len(valid))
        cur.execute(f"SELECT event_id FROM event_ledger WHERE event_id IN ({keys})", tuple(valid))
        for (event_id,) in cur.fetchall():
            del valid[event_id]

    for r in valid.values():
        if not windows.add(r.sensor_id, r.event_time, r.temperature_c):
            late.append((r.event_id, r.sensor_id, r.event_time, r.temperature_c,
                         policy.window_start(r.event_time),
                         windows.clocks[r.sensor_id] - policy.allowance))

    if valid:
        cur.executemany("INSERT INTO event_ledger (event_id) VALUES (%s)",
                        [(event_id,) for event_id in valid])
    if late:
        cur.executemany(
            "INSERT INTO late_events (event_id, sensor_id, event_time, temperature_c, "
            "window_start, watermark) VALUES (%s, %s, %s, %s, %s, %s)", late)
    if dead:
        cur.executemany(
            "INSERT INTO dead_letters (source_ref, message_key, payload, reason) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (source_ref) DO NOTHING", dead)

    changed = [(k, v) for k, v in windows.clocks.items() if clocks.get(k) != v]
    if changed:
        cur.executemany(
            "INSERT INTO sensor_clock (sensor_id, max_seen) VALUES (%s, %s) "
            "ON CONFLICT (sensor_id) DO UPDATE SET max_seen = excluded.max_seen", changed)

    if windows.deltas:
        # Only fetch touched windows. Use integer sums to avoid compounding rounding errors.
        pairs = ", ".join(["(%s, %s)"] * len(windows.deltas))
        params = tuple(item for pair in windows.deltas for item in pair)
        cur.execute("SELECT sensor_id, window_start, event_count, temperature_sum "
                    f"FROM sensor_windows WHERE (sensor_id, window_start) IN ({pairs})", params)
        for sensor, start, count, total in cur.fetchall():
            stats = windows.deltas[sensor, start]
            stats.count += count
            stats.total += total
        cur.executemany(
            "INSERT INTO sensor_windows (sensor_id, window_start, event_count, "
            "temperature_sum, average_c) VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (sensor_id, window_start) DO UPDATE SET "
            "event_count = excluded.event_count, temperature_sum = excluded.temperature_sum, "
            "average_c = excluded.average_c",
            [(s, t, a.count, a.total, a.average) for (s, t), a in windows.deltas.items()],
        )
