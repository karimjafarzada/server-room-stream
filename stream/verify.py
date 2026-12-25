"""A separate Pandas calculation from the saved wire payloads in arrival order."""
import json
import math
import re
from pathlib import Path

import pandas as pd

from stream.config import DATA, REPLAY, STUDENT_ID, Source


def reference(path: Path):
    # Independently implement the brief. Do not import the streaming parser or window logic.
    width, grace = {0: (30, 10), 1: (60, 30), 2: (120, 60)}[int(STUDENT_ID) % 3]
    valid, invalid = [], set()
    total = 0
    with path.open(encoding="utf-8") as handle:
        for total, line in enumerate(handle, 1):
            item = json.loads(line)
            try:
                pairs = json.loads(item["payload"], object_pairs_hook=list)
                obj = dict(pairs)
                ok = (
                    len(pairs) == len(obj) == 4
                    and set(obj) == {"event_id", "sensor_id", "event_time", "temperature_c"}
                    and all(re.fullmatch("[A-Za-z0-9_-]{1,64}", obj[k])
                            for k in ("event_id", "sensor_id"))
                    and item["key"] == obj["sensor_id"]
                    and type(obj["event_time"]) is int
                    and 946684800 <= obj["event_time"] < 4102444800
                    and type(obj["temperature_c"]) is int
                    and -40 <= obj["temperature_c"] <= 125
                    and len(item["payload"].encode()) <= 4096
                    and item["payload"].lstrip().startswith("{")
                )
            except (TypeError, ValueError, RecursionError, OverflowError):
                ok = False
            if ok:
                valid.append(obj)
            else:
                invalid.add(f"line:{total}")

    if not valid:
        raise ValueError("Replay has no valid readings")
    frame = pd.DataFrame(valid).drop_duplicates("event_id").copy()
    frame["window_start"] = frame["event_time"].floordiv(width) * width
    highest = frame.groupby("sensor_id", sort=False)["event_time"].cummax()
    # Including the current row in cummax is safe. It cannot close its own window.
    expired = highest >= frame["window_start"] + width + grace
    accepted = frame.loc[~expired]
    grouped = accepted.groupby(["sensor_id", "window_start"])["temperature_c"]
    stats = grouped.agg(["count", "sum", "mean"])
    return {
        "records": total,
        "accepted": len(accepted),
        "reordered": int((frame["event_time"] < highest).sum()),
        "windows": {idx: (int(n), int(s), float(mean))
                    for idx, n, s, mean in stats.itertuples(name=None)},
        "ledger": set(frame["event_id"]),
        "late": set(frame.loc[expired, "event_id"]),
        "bad": invalid,
    }


def compare(cur, ref):
    cur.execute("SELECT sensor_id, window_start, event_count, temperature_sum, average_c "
                "FROM sensor_windows")
    actual = {(r[0], r[1]): r[2:] for r in cur.fetchall()}
    expected = ref["windows"]
    if actual.keys() != expected.keys():
        raise AssertionError(f"Window keys differ: {sorted(actual.keys() ^ expected.keys())[:5]}")
    for k, (n, total, mean) in expected.items():
        values = actual[k]
        if tuple(values[:2]) != (n, total) or not math.isclose(values[2], mean, abs_tol=1e-10):
            raise AssertionError(f"{k}: database={values}, replay={(n, total, mean)}")
    for name, query in [
        ("ledger", "SELECT event_id FROM event_ledger"),
        ("late", "SELECT event_id FROM late_events"),
        ("bad", "SELECT source_ref FROM dead_letters"),
    ]:
        cur.execute(query)
        found = {r[0] for r in cur.fetchall()}
        if found != ref[name]:
            raise AssertionError(f"{name}: mismatched IDs {sorted(found ^ ref[name])[:5]}")
    cur.execute("SELECT count(*) FROM dead_letters WHERE reason IS NULL OR length(reason)=0")
    if cur.fetchone()[0]:
        raise AssertionError("Missing dead-letter reasons")
    return {k: len(v) if isinstance(v, (set, dict)) else v for k, v in ref.items()}


def main():
    from stream.db import connect

    report = DATA / "measurement.json"
    if not report.exists():
        raise SystemExit("Replay has not finished. Check docker compose logs producer")
    measurement = json.loads(report.read_text())
    if measurement["profile"] != Source.from_env().profile:
        raise SystemExit("Configuration does not match the recorded run")
    ref = reference(REPLAY)
    if measurement["records"] != ref["records"]:
        raise AssertionError("Replay length differs from the published record count")
    with connect() as db, db.transaction(), db.cursor() as cur:
        summary = compare(cur, ref)
    print("PASS: Pandas and PostgreSQL agree")
    print(json.dumps({**measurement, **summary}, indent=2))


if __name__ == "__main__":
    main()
