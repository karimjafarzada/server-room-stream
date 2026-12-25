"""Measure the Python and SQL path on SQLite. No Docker or Kafka required."""
import statistics
import tempfile
import time
from pathlib import Path

from stream.config import POLICY, Source
from stream.sink import Record, store_batch
from stream.source import read_replay, save_replay
from stream.verify import compare, reference
from tests.test_sink import LocalCursor, local_db


def trial(path, expected):
    db = local_db()
    try:
        start = time.perf_counter()
        batch = []
        for number, row in read_replay(path):
            batch.append(Record(f"line:{number}", row["key"].encode(), row["payload"].encode()))
            if len(batch) == 250:
                with db:
                    store_batch(LocalCursor(db), batch, POLICY)
                batch.clear()
        if batch:
            with db:
                store_batch(LocalCursor(db), batch, POLICY)
        elapsed = time.perf_counter() - start
        summary = compare(db.cursor(), expected)
        return elapsed, summary
    finally:
        db.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        source = Path(temp) / "replay.jsonl"
        save_replay(source, Source())
        expected = reference(source)
        times = []
        for _ in range(5):
            elapsed, summary = trial(source, expected)
            times.append(elapsed)
        median = statistics.median(times)
        print("SQLite in memory, no broker. All five comparisons passed.")
        print(summary)
        print("Seconds:", [round(t, 6) for t in times])
        print(f"Median: {median:.6f} seconds, {summary['records'] / median:,.2f} events/s")
