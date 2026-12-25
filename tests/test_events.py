import json
import unittest

from stream.events import Invalid, parse


class ValidationTests(unittest.TestCase):
    row = dict(event_id="r1", sensor_id="s1", event_time=1767225600, temperature_c=23)

    def test_reading(self):
        self.assertEqual(parse(json.dumps(self.row).encode(), b"s1").temperature_c, 23)

    def test_invalid_fields(self):
        for field, value in [
            ("event_id", ""), ("sensor_id", "s 1"), ("sensor_id", "s" * 65),
            ("event_time", True), ("event_time", 0), ("event_time", 1e99),
            ("temperature_c", False), ("temperature_c", 126), ("temperature_c", None),
            ("temperature_c", "26"), ("temperature_c", float("nan")), ("extra", 1),
        ]:
            with self.subTest(field=field, value=value), self.assertRaises(Invalid):
                parse(json.dumps({**self.row, field: value}).encode(), b"s1")
        with self.assertRaisesRegex(Invalid, "key"):
            parse(json.dumps(self.row).encode(), b"s2")

    def test_bad_json(self):
        for raw in (b"", None, b"\xff", b"\x00", b"{", b"null", b"[]" , b"{}",
                    b'{"x":1,"x":2}', b"[" * 1500, b"x" * 4097):
            with self.assertRaises(Invalid):
                parse(raw, b"s1")
