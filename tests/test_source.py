import tempfile
import unittest
from pathlib import Path

from stream.config import POLICY, Source
from stream.events import Invalid, parse
from stream.source import read_replay, save_replay, scheduled
from stream.windows import Policy, Windows


class SourceTests(unittest.TestCase):
    def test_profile(self):
        self.assertEqual(POLICY, Policy(120, 60))

    def test_deterministic_file_and_seed(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "events.jsonl"
            save_replay(f, Source())
            first = f.read_bytes()
            self.assertEqual(len(list(read_replay(f))), 4320)
            save_replay(f, Source())
            self.assertEqual(f.read_bytes(), first)
            save_replay(f, Source(seed=23))
            self.assertNotEqual(f.read_bytes(), first)

    def test_real_arrival_order_and_fault_rates(self):
        for rem in "012":
            state = Windows(Policy.for_student(rem), {})
            last_send, bad, reordered, expired = -1, 0, 0, 0
            ids = set()
            for item in scheduled(Source()):
                sensor, at = item["key"], item["send_at"]
                self.assertGreaterEqual(at, last_send)
                last_send = at
                try:
                    r = parse(item["payload"].encode(), sensor.encode())
                except Invalid:
                    bad += 1
                    continue
                self.assertNotIn(r.event_id, ids)
                ids.add(r.event_id)
                reordered += r.event_time < state.clocks.get(sensor, 0)
                expired += not state.add(sensor, r.event_time, r.temperature_c)
            self.assertEqual((bad, reordered, expired), (44, 216, 108))
            self.assertEqual(sum(w.count for w in state.deltas.values()), 4168)

    def test_configurable_injection(self):
        for pct, number in [(0, 0), (40, 480)]:
            cfg = Source(ticks=200, late_pct=0, bad_pct=pct)
            count = 0
            for item in scheduled(cfg):
                try:
                    parse(item["payload"].encode(), item["key"].encode())
                except Invalid:
                    count += 1
            self.assertEqual(count, number)
        with self.assertRaises(ValueError):
            Source(late_pct=35, bad_pct=10)
