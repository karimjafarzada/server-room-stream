import tempfile
import unittest
from pathlib import Path

from stream.config import POLICY, Source
from stream.sink import Record, store_batch
from stream.source import read_replay, save_replay
from stream.verify import compare, reference
from tests.test_sink import LocalCursor, local_db


class VerificationTests(unittest.TestCase):
    def test_reference_detects_changes(self):
        db = local_db()
        self.addCleanup(db.close)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "events.jsonl"
            save_replay(path, Source())
            ref = reference(path)
            records = [Record(f"line:{n}", r["key"].encode(), r["payload"].encode())
                       for n, r in read_replay(path)]
            for i in range(0, len(records), 117):
                with db:
                    store_batch(LocalCursor(db), records[i:i+117], POLICY)
            summary = compare(db.cursor(), ref)
            self.assertEqual(summary, {"records": 4320, "accepted": 4168, "reordered": 216,
                                       "windows": 180, "ledger": 4276, "late": 108, "bad": 44})
            for sql in ("UPDATE sensor_windows SET average_c = 42",
                        "UPDATE sensor_windows SET event_count = 999",
                        "DELETE FROM sensor_windows", "DELETE FROM late_events",
                        "DELETE FROM dead_letters"):
                with self.subTest(sql=sql), self.assertRaises(AssertionError):
                    with db:
                        db.execute(sql)
                        compare(db.cursor(), ref)
