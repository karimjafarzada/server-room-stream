import unittest

from stream.windows import Policy, Windows


class WindowTests(unittest.TestCase):
    def test_id_mapping(self):
        self.assertEqual(Policy.for_student("003"), Policy(30, 10))
        self.assertEqual(Policy.for_student("100"), Policy(60, 30))
        self.assertEqual(Policy.for_student("101"), Policy(120, 60))
        for bad in ("", "nan", "-2", "4.0"):
            with self.assertRaises(ValueError):
                Policy.for_student(bad)

    def test_boundaries_and_averages(self):
        for rem in "012":
            policy = Policy.for_student(rem)
            w, a = policy.width, policy.allowance
            stream = Windows(policy, {})
            self.assertTrue(stream.add("A", w - 1, 10))
            self.assertTrue(stream.add("A", w, 25))
            self.assertTrue(stream.add("A", w + a - 1, 40))
            self.assertTrue(stream.add("A", 0, 21))
            self.assertEqual(stream.deltas["A", 0].average, 15.5)
            self.assertTrue(stream.add("A", w + a, 10))
            self.assertFalse(stream.add("A", w - 1, 100))
            self.assertEqual(stream.deltas["A", 0].count, 2)
            self.assertEqual(stream.deltas["A", w].count, 3)

    def test_sensor_local_watermark_and_restart(self):
        stream = Windows(Policy(30, 10), {"A": 100})
        self.assertFalse(stream.add("A", 89, 18))
        self.assertTrue(stream.add("B", 1, 20))
        self.assertTrue(stream.add("A", 91, 19))
        self.assertEqual(stream.clocks, {"A": 100, "B": 1})
