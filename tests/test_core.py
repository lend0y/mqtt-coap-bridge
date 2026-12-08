"""Uji unit sederhana: python -m unittest discover -s tests"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "bridge"))

from common import BRIDGE_TAG, build_message, decode_and_validate, encode, make_payload  # noqa: E402
from converter import SeenIds  # noqa: E402


class MessageTest(unittest.TestCase):
    def test_round_trip_valid(self):
        msg = build_message("T-01", 7, "unit-test", make_payload(1024, "x"))
        decoded, reason = decode_and_validate(encode(msg))
        self.assertEqual(reason, "ok")
        self.assertEqual(decoded["id"], "T-01-000007")
        self.assertEqual(len(decoded["payload"]), 1024)

    def test_tampered_payload_rejected(self):
        msg = build_message("T-01", 1, "unit-test", make_payload(64, "x"))
        msg["payload"] = msg["payload"][:-1] + ("A" if msg["payload"][-1] != "A" else "B")
        decoded, reason = decode_and_validate(encode(msg))
        self.assertIsNone(decoded)
        self.assertIn("hash", reason)

    def test_missing_field_and_bad_json(self):
        msg = build_message("T-01", 1, "unit-test", "abc")
        del msg["sent_ts"]
        self.assertIsNone(decode_and_validate(encode(msg))[0])
        self.assertIsNone(decode_and_validate(b"{not json")[0])

    def test_payload_size_exact(self):
        for size in (1, 100, 204800):
            self.assertEqual(len(make_payload(size, "s")), size)


class DedupTest(unittest.TestCase):
    def test_seen_ids(self):
        seen = SeenIds(limit=2)
        self.assertTrue(seen.add_if_new("a"))
        self.assertFalse(seen.add_if_new("a"))
        seen.add_if_new("b")
        seen.add_if_new("c")  # "a" terbuang karena batas LRU
        self.assertTrue(seen.add_if_new("a"))

    def test_bridge_tag_constant(self):
        self.assertEqual(BRIDGE_TAG, "conversion-server")


if __name__ == "__main__":
    unittest.main()
