"""Run the same transaction body offline, substituting SQLite for the SQL transport."""
import json
import sqlite3
import unittest
from pathlib import Path

from stream.config import POLICY, Source
from stream.sink import Record, check_profile, store_batch
from stream.source import START, scheduled

SCHEMA = Path(__file__).resolve().parents[1] / "sql" / "001_schema.sql"


class LocalCursor:
    """The SQL subset is shared. SQLite has one writer and uses '?' parameters."""

    def __init__(self, db):
        self.cursor = db.cursor()

    def execute(self, sql, args=()):
        self.cursor.execute(sql.replace("%s", "?").replace(" FOR UPDATE", ""), args)

    def executemany(self, sql, args):
        self.cursor.executemany(sql.replace("%s", "?"), args)

    def fetchone(self):
        return self.cursor.fetchone()

    def fetchall(self):
        return self.cursor.fetchall()


def local_db():
    db = sqlite3.connect(":memory:")
    db.execute("PRAGMA foreign_keys = ON")
    db.executescript(SCHEMA.read_text())
    with db:
        check_profile(LocalCursor(db), Source().profile)
    return db


def reading(i, at, value):
    raw = json.dumps(dict(event_id=f"e{i}", sensor_id="r1",
                          event_time=START + at, temperature_c=value)).encode()
    return Record(f"line:{i}", b"r1", raw)


class SinkTests(unittest.TestCase):
    def setUp(self):
        self.db = local_db()
        self.addCleanup(self.db.close)

    def send(self, messages):
        with self.db:
            store_batch(LocalCursor(self.db), messages, POLICY)

    def test_repeated_batch_and_in_batch_duplicate(self):
        first = reading(1, 0, 20)
        second = reading(2, 5, 25)
        self.send([first, second, first])
        self.send([second, first])
        self.send([reading(3, 6, 24)])
        row = self.db.execute("SELECT event_count, temperature_sum, average_c FROM sensor_windows")
        self.assertEqual(row.fetchall(), [(3, 69, 23.0)])

    def test_expiry_is_persistent_across_batches(self):
        self.send([reading(1, 179, 19)])
        self.send([reading(2, 60, 24), reading(3, 180, 20)])
        self.send([reading(4, 119, 21), reading(2, 60, 24)])
        self.assertEqual(self.db.execute("SELECT event_id FROM late_events").fetchall(), [("e4",)])
        self.assertEqual(self.db.execute("SELECT sum(event_count) FROM sensor_windows").fetchone(), (3,))

    def test_malformed_burst_then_recovery(self):
        bad = [Record(f"bad:{i}", b"x", b"\xff\x00{") for i in range(1000)]
        self.send(bad)
        self.send(bad + [reading(9, 3, 20)])
        self.assertEqual(self.db.execute("SELECT count(*) FROM dead_letters WHERE length(reason)>0")
                         .fetchone(), (1000,))
        self.assertEqual(self.db.execute("SELECT count(*) FROM event_ledger").fetchone(), (1,))

    def test_sql_failure_rolls_back_receipts_and_windows(self):
        with self.assertRaises(RuntimeError), self.db:
            store_batch(LocalCursor(self.db), [reading(1, 3, 24)], POLICY)
            raise RuntimeError("simulated failure before commit")
        for table in ("event_ledger", "sensor_windows", "sensor_clock"):
            self.assertFalse(self.db.execute(f"SELECT * FROM {table}").fetchall())
        self.send([reading(1, 3, 24)])
        self.assertEqual(self.db.execute("SELECT event_count FROM sensor_windows").fetchone(), (1,))

    def test_reject_mixed_source(self):
        with self.assertRaisesRegex(ValueError, "Configuration changed"), self.db:
            check_profile(LocalCursor(self.db), Source(seed=7).profile)

    def test_loss_of_offsets_then_full_replay(self):
        records = [Record(f"line:{n}", row["key"].encode(), row["payload"].encode())
                   for n, row in enumerate(scheduled(Source()), 1)]
        for i in range(0, len(records), 173):
            self.send(records[i:i+173])
        first = list(self.db.iterdump())
        for i in range(0, len(records), 250):
            self.send(records[i:i+250])
        self.assertEqual(first, list(self.db.iterdump()))
        for table, n in (("sensor_windows", 180), ("event_ledger", 4276),
                         ("late_events", 108), ("dead_letters", 44), ("sensor_clock", 6)):
            self.assertEqual(self.db.execute(f"SELECT count(*) FROM {table}").fetchone(), (n,))
