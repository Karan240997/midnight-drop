from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
import sqlite3
import tempfile
import unittest

from midnight_store import bounds, day_start, init, publish, served, stage


class PublicationTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "revenue.sqlite"
        init(self.db)
        self.day = "2026-11-01"
        self.start, self.end = bounds(date.fromisoformat(self.day))

    def stage(self, cutoff):
        return stage(self.db, self.start, self.end, cutoff)

    def test_chicago_day_lengths_and_fixed_24h_rejection(self):
        start, end = bounds(date(2026, 3, 8))
        self.assertEqual(end - start, timedelta(hours=23))
        self.assertEqual(self.end - self.start, timedelta(hours=25))
        self.assertEqual(day_start(start, end), "2026-03-08")
        for wrong in (None, self.start, self.start + timedelta(hours=24)):
            with self.assertRaises(ValueError):
                day_start(self.start, wrong)

    def test_staging_not_serving_and_late_refund(self):
        publish(self.db, *self.stage(4))
        self.assertEqual(served(self.db, self.day), (4, 9500, 4))
        revision = self.stage(7)
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute(
                "SELECT cents, event_count FROM revision WHERE day=? AND cutoff=7", (self.day,)
            ).fetchone(), (6500, 5))
            wrong_end = (self.start + timedelta(hours=24)).isoformat()
            self.assertEqual(db.execute(
                "SELECT sum(cents) FROM raw WHERE seq<=4 AND effective_at>=? AND effective_at<?",
                (self.start.isoformat(), wrong_end),
            ).fetchone(), (9000,))
        with self.assertRaisesRegex(ValueError, "quality gate"):
            publish(self.db, *revision, fail_gate=True)
        self.assertEqual(served(self.db, self.day), (4, 9500, 4))
        self.assertEqual(publish(self.db, *self.stage(7)), "published")
        self.assertEqual(served(self.db, self.day), (7, 6500, 5))
        self.assertEqual(publish(self.db, *revision), "already published")
        with self.assertRaisesRegex(ValueError, "stale publication"):
            publish(self.db, self.day, 4)
        self.assertEqual(served(self.db, self.day), (7, 6500, 5))

    def test_exact_end_belongs_to_next_day(self):
        next_day = date(2026, 11, 2)
        publish(self.db, *stage(self.db, *bounds(next_day), 7))
        self.assertEqual(served(self.db, next_day.isoformat()), (7, 1200, 1))
        self.assertIsNone(served(self.db, self.day))

    def test_uncommitted_or_conflicting_inputs_fail_closed(self):
        for invalid in (0, True, 8):
            with self.assertRaises(ValueError):
                self.stage(invalid)
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("INSERT INTO raw VALUES (8, 'sale-a', '2026-11-01T06:30:00+00:00', 1)")
        with self.assertRaisesRegex(ValueError, "conflicting payload"):
            self.stage(8)
        self.assertIsNone(served(self.db, self.day))


if __name__ == "__main__":
    unittest.main()
