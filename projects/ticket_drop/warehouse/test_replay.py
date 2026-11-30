from contextlib import redirect_stdout
import io
import unittest

import duckdb

from replay import Drill, GateError, REFUND, SALE_30, SALE_65, main_drill


class ReplayTest(unittest.TestCase):
    def setUp(self):
        conn = duckdb.connect(":memory:")
        self.addCleanup(conn.close)
        self.d = Drill(conn.cursor())

    def test_live_walkthrough(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            main_drill(self.d)
        self.assertIn("rows=5, distinct=3, gross=$125.00, refunds=$60.00, net=$65.00", buf.getvalue())
        self.assertIn("rows=3, distinct=3, gross=$95.00, refunds=$30.00, net=$65.00, cursor=6", buf.getvalue())

    def test_manifest_requires_contiguous_unique_landing_sequence(self):
        for seq, payload in [(1, SALE_65), (1, SALE_65), (3, SALE_30)]:
            self.d.land(seq, payload)
        with self.assertRaisesRegex(GateError, "gap, duplicate sequence"):
            self.d.publish(self.d.manifest(0, 3))
        self.assertEqual(self.d.head(), (0, ""))
        self.assertEqual(self.d.rows(), [])

    def test_captured_manifest_fails_closed_after_source_change(self):
        self.d.land(1, SALE_65)
        planned = self.d.manifest(0, 1)
        self.d.exec(f"UPDATE {self.d.raw} SET cents=6501 WHERE seq=1")
        with self.assertRaisesRegex(GateError, "changed input"):
            self.d.publish(planned)
        self.assertEqual(self.d.head(), (0, ""))
        self.assertEqual(self.d.rows(), [])

    def test_stale_and_exact_retry(self):
        self.d.land(1, SALE_65)
        first = self.d.manifest(0, 1)
        self.assertEqual(self.d.publish(first), "published")
        self.assertEqual(self.d.publish(first), "already applied")
        self.d.land(2, SALE_30)
        self.d.publish(self.d.manifest(1, 2))
        with self.assertRaisesRegex(GateError, "predecessor"):
            self.d.publish(first)
        self.assertEqual(self.d.head()[0], 2)

    def test_same_amount_different_time_still_collides(self):
        self.d.land(1, REFUND)
        self.d.land(2, (*REFUND[:3], "2026-11-01T23:08:00Z"))
        with self.assertRaisesRegex(GateError, "conflicting immutable"):
            self.d.publish(self.d.manifest(0, 2))
        self.assertEqual(self.d.head(), (0, ""))
        self.assertEqual(self.d.rows(), [])

    def test_existing_target_duplicates_cannot_be_hidden(self):
        self.d.land(1, SALE_65)
        self.d.publish(self.d.manifest(0, 1))
        self.d.exec(f"INSERT INTO {self.d.target} VALUES (?,?,?,?)", SALE_65)
        self.d.land(2, SALE_30)
        with self.assertRaisesRegex(GateError, "duplicate business keys"):
            self.d.publish(self.d.manifest(1, 2))
        self.assertEqual(self.d.head()[0], 1)


if __name__ == "__main__":
    unittest.main()
