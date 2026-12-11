from contextlib import closing
from dataclasses import asdict
import json
import sqlite3
import unittest

from incremental_projection import advance, init_projection, stored_cut
from ledger import Collision, Event, snapshot
from publication import build, dense_receipts, fixture
from receipts import Receipt


class IncrementalProjectionTests(unittest.TestCase):
    def setUp(self):
        self.source = self.enterContext(closing(sqlite3.connect(":memory:")))
        fixture(self.source)
        self.target = self.enterContext(closing(sqlite3.connect(":memory:")))
        init_projection(self.target)

    def run_cut(self, p, q, *, generation="v1"):
        frontier = {0: p, 1: q}
        receipts = dense_receipts(self.source, "tickets", frontier)
        return advance(self.target, "tickets", generation, frontier, reversed(receipts))

    def test_an_earlier_arrival_becomes_eligible_after_other_partition(self):
        self.assertEqual(self.run_cut(2, 2), (4, 3))
        self.assertEqual(snapshot(self.target)["net_cents"], 9500)
        self.assertEqual(self.run_cut(3, 2), (1, 1))
        self.assertEqual(self.run_cut(3, 2), (0, 0))
        self.assertEqual(stored_cut(self.target), ("tickets", "v1", {0: 3, 1: 2}))
        self.assertEqual(snapshot(self.target)["net_cents"], 6500)
        expected = json.loads(build(self.source, "tickets", "v1", {0: 3, 1: 2}))
        rows = [json.loads(row[0]) for row in self.target.execute(
            "SELECT payload FROM event ORDER BY id"
        )]
        self.assertEqual(rows, expected["output"]["events"])

    def test_incompatible_and_regressed_cuts_preserve_state(self):
        self.run_cut(2, 2)
        with self.assertRaisesRegex(ValueError, "regressed"):
            self.run_cut(3, 1)
        with self.assertRaisesRegex(ValueError, "incompatible"):
            self.run_cut(3, 2, generation="v2")
        self.assertEqual(stored_cut(self.target), ("tickets", "v1", {0: 2, 1: 2}))
        self.assertEqual(snapshot(self.target)["net_cents"], 9500)

    def test_inexact_deltas_fail_closed(self):
        self.run_cut(2, 2)
        refund = dense_receipts(self.source, "tickets", {0: 3, 1: 2})[2]
        for records, message in [
            ([], "missing"),
            ([refund, refund], "duplicate"),
            ([refund], "outside"),
        ]:
            frontier = {0: 2, 1: 2} if message == "outside" else {0: 3, 1: 2}
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                advance(self.target, "tickets", "v1", frontier, records)
        self.assertEqual(stored_cut(self.target), ("tickets", "v1", {0: 2, 1: 2}))
        self.assertEqual(snapshot(self.target)["net_cents"], 9500)

    def test_later_collision_rolls_back_refund_and_cursor(self):
        self.run_cut(2, 2)
        refund = dense_receipts(self.source, "tickets", {0: 3, 1: 2})[2]
        bad = Event("sale-b", "order-b", "sale", 99, "2026-11-30T23:00:00Z")
        collision = Receipt("tickets", 1, 2, b"order-b", json.dumps(asdict(bad)).encode())
        with self.assertRaises(Collision):
            advance(self.target, "tickets", "v1", {0: 3, 1: 3}, [refund, collision])
        self.assertEqual(stored_cut(self.target), ("tickets", "v1", {0: 2, 1: 2}))
        self.assertEqual(snapshot(self.target)["net_cents"], 9500)
        self.assertEqual(self.run_cut(3, 2), (1, 1))


if __name__ == "__main__":
    unittest.main()
