from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Barrier, Event
import unittest

from publication import build, fixture, init_publication, publish, read


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        fixture(self.db)
        init_publication(self.db)

    def candidate(self, p, q, *, generation="demo-v1"):
        return build(self.db, "tickets", generation, {0: p, 1: q})

    def test_exact_rows_and_reverse_delivery(self):
        with closing(sqlite3.connect(":memory:")) as reverse:
            fixture(reverse, reverse=True)
            runs = [
                (2, 1, 3, 9500, ["refund-a-1", "sale-a", "sale-b"]),
                (3, 1, 4, 6500, ["refund-a-1", "refund-a-2", "sale-a", "sale-b"]),
                (2, 2, 4, 9500, ["refund-a-1", "sale-a", "sale-b"]),
                (3, 2, 5, 6500, ["refund-a-1", "refund-a-2", "sale-a", "sale-b"]),
            ]
            for p, q, receipts, net, ids in runs:
                with self.subTest(p=p, q=q):
                    actual = self.candidate(p, q)
                    self.assertEqual(actual, build(reverse, "tickets", "demo-v1", {1: q, 0: p}))
                    m = json.loads(actual)
                    self.assertEqual(m["frontier"], [[0, p], [1, q]])
                    self.assertEqual(m["receipt_count"], receipts)
                    self.assertEqual([r["event_id"] for r in m["output"]["events"]], ids)
                    self.assertEqual(m["output"]["daily_net_and_count"], [["2026-11-30", net, len(ids)]])

    def test_regression_and_both_orders(self):
        for first, second in [((3, 1), (2, 2)), ((2, 2), (3, 1))]:
            with self.subTest(first=first), closing(sqlite3.connect(":memory:")) as writer:
                init_publication(writer)
                accepted = self.candidate(*first)
                self.assertEqual(publish(writer, accepted, 0), "published")
                self.assertEqual(publish(writer, self.candidate(*second), 1), "regressed_frontier")
                self.assertEqual(read(writer), (1, accepted))
                self.assertEqual(publish(writer, self.candidate(3, 2), 1), "published")

    def test_equal_frontier_and_incompatible_identity(self):
        a = self.candidate(3, 1)
        self.assertEqual(publish(self.db, a, 0), "published")
        self.assertEqual(publish(self.db, a, 1), "unchanged")
        # Same canonical ledger, different raw delivery bytes, so not the same manifest.
        with self.db:
            self.db.execute("""UPDATE transport_receipt SET message_value=?
                               WHERE partition_id=0 AND offset_id=0""",
                            (b" " + self.db.execute("""SELECT message_value FROM transport_receipt
                                WHERE partition_id=0 AND offset_id=0""").fetchone()[0],))
        self.assertEqual(publish(self.db, self.candidate(3, 1), 1), "conflicting_manifest")
        alternate = self.candidate(3, 1, generation="demo-v2")
        self.assertEqual(publish(self.db, alternate, 1), "incompatible_source")
        missing = build(self.db, "tickets", "demo-v1", {0: 3})
        self.assertEqual(publish(self.db, missing, 1), "incompatible_source")
        self.assertEqual(read(self.db), (1, a))

    def test_dense_gap_fails_before_publication(self):
        with self.db:
            self.db.execute("DELETE FROM transport_receipt WHERE partition_id=1 AND offset_id=1")
        with self.assertRaisesRegex(ValueError, "missing dense receipt"):
            self.candidate(3, 2)

    def test_concurrent_builders_cannot_overwrite_visible_a(self):
        a, b, joined = self.candidate(3, 1), self.candidate(2, 2), self.candidate(3, 2)
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "publication.db"
            with closing(sqlite3.connect(path)) as db:
                init_publication(db)
                self.assertEqual(publish(db, self.candidate(2, 1), 0), "published")
            ready, a_done = Barrier(2, timeout=10), Event()

            def worker(candidate, first):
                with closing(sqlite3.connect(path)) as db:
                    start = read(db)[0]
                    ready.wait()
                    if first:
                        result = publish(db, candidate, start)
                        a_done.set()
                        return start, result
                    if not a_done.wait(10):
                        raise TimeoutError("build A did not publish")
                    stale = publish(db, candidate, start)
                    current = read(db)
                    return start, stale, current, publish(db, candidate, current[0])

            with ThreadPoolExecutor() as pool:
                first = pool.submit(worker, a, True)
                second = pool.submit(worker, b, False)
                self.assertEqual(first.result(timeout=20), (1, "published"))
                self.assertEqual(second.result(timeout=20), (1, "stale_revision", (2, a), "regressed_frontier"))
            with closing(sqlite3.connect(path)) as reader:
                self.assertEqual(read(reader), (2, a))
                self.assertEqual(publish(reader, joined, 2), "published")
                self.assertEqual(read(reader), (3, joined))


if __name__ == "__main__":
    unittest.main()
