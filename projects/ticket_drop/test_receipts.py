from dataclasses import asdict, replace
from datetime import date, datetime
import json
import sqlite3
import unittest
from types import SimpleNamespace

from ledger import Collision, incident, init, snapshot
from receipts import acknowledged_offsets, init_receipts, manifest, prefix, record


class ReceiptTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        init(self.db)
        init_receipts(self.db)
        self.event = incident()[0]

    def write(self, offset, event=None, *, indent=None):
        e = event or self.event
        value = json.dumps(asdict(e), indent=indent).encode()
        return record(self.db, "tickets", 0, offset, e.order_id.encode(), value)

    def test_replays_and_duplicate_receipts(self):
        self.assertEqual(self.write(0), 1)
        self.assertEqual(self.write(0), 0)
        self.assertEqual(self.write(1), 0)
        self.assertEqual(snapshot(self.db)["net_cents"], 6500)
        rows = prefix(self.db, "tickets", 2)
        self.assertEqual([r.offset for r in rows], [0, 1])
        self.assertEqual(rows[0].value, rows[1].value)
        self.assertNotEqual(manifest(rows[:1]), manifest(rows))

    def test_same_coordinate_disallows_different_bytes(self):
        self.write(0)
        with self.assertRaisesRegex(Collision, "transport"):
            self.write(0, indent=2)
        self.assertEqual(len(prefix(self.db, "tickets", 1)), 1)
        self.assertEqual(snapshot(self.db)["unique_events"], 1)

    def test_event_collision_rolls_back_receipt(self):
        self.write(0)
        with self.assertRaisesRegex(Collision, "event ID"):
            self.write(1, replace(self.event, cents=1))
        self.assertEqual(self.write(1), 0, "a rolled-back offset can be retried")
        self.assertEqual(snapshot(self.db)["net_cents"], 6500)

    def test_missing_duplicate_receipt_fails_prefix(self):
        self.write(0)
        self.write(2)
        with self.assertRaisesRegex(ValueError, "gap"):
            prefix(self.db, "tickets", 3)
        self.assertEqual(prefix(self.db, "tickets", 1)[0].offset, 0)


class AcknowledgedOffsetsTest(unittest.TestCase):
    @staticmethod
    def result(partition, offset, *, topic="tickets", error=None):
        return SimpleNamespace(topic=topic, partition=partition, offset=offset, error=error)

    def test_exact_nonnegative_vector_in_any_order(self):
        self.assertEqual(
            acknowledged_offsets("tickets", (0, 1), [self.result(1, 2), self.result(0, 0)]),
            {0: 0, 1: 2},
        )

    def test_unusable_readback_never_yields_a_frontier(self):
        first, second = self.result(0, 3), self.result(1, 2)
        cases = {
            "empty": [],
            "missing": [first],
            "duplicate": [first, first, second],
            "extra": [first, second, self.result(2, 1)],
            "wrong topic": [first, self.result(1, 2, topic="other")],
            "partition error": [first, self.result(1, 2, error=ValueError("group denied"))],
            "uninitialized": [first, self.result(1, -1001)],
            "ambiguous": [first, self.result(1, True)],
        }
        for name, rows in cases.items():
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "readback"):
                acknowledged_offsets("tickets", (0, 1), rows)
