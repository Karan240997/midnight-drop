from dataclasses import replace
import sqlite3
import unittest

from ledger import Collision, incident, ingest, init, snapshot


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        init(self.db)

    def test_replay_preserves_net(self):
        self.assertEqual(ingest(self.db, incident()), 3)
        before = snapshot(self.db)
        self.assertEqual(before["net_cents"], 9500)
        self.assertEqual(ingest(self.db, incident()), 0)
        self.assertEqual(snapshot(self.db), before)

    def test_out_of_order_refund_reconciles(self):
        order = incident()
        ingest(self.db, [order[-1]])
        self.assertEqual(snapshot(self.db)["unresolved_refund_orders"], 1)
        ingest(self.db, order[:-1])
        self.assertEqual(snapshot(self.db)["unresolved_refund_orders"], 0)
        self.assertEqual(snapshot(self.db)["net_cents"], 9500)

    def test_collision_rolls_back_new_rows(self):
        first, second, *_ = incident()
        ingest(self.db, [first])
        with self.assertRaises(Collision):
            ingest(self.db, [second, replace(first, cents=1)])
        self.assertEqual(snapshot(self.db)["unique_events"], 1)
        self.assertEqual(snapshot(self.db)["net_cents"], 6500)

    def test_invalid_event_rolls_back_whole_batch(self):
        first, second, *_ = incident()
        with self.assertRaises(ValueError):
            ingest(self.db, [first, replace(second, cents=-1)])
        self.assertEqual(snapshot(self.db)["unique_events"], 0)

    def test_replay_across_reconnection(self):
        import tempfile
        from pathlib import Path
        from contextlib import closing
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ledger.sqlite"
            with closing(sqlite3.connect(path)) as db:
                init(db)
                ingest(db, incident())
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(ingest(db, incident()), 0)
                self.assertEqual(snapshot(db)["net_cents"], 9500)
