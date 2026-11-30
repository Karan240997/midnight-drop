"""Warehouse-evidence checks; requires the joint Kafka/dbt dependencies."""
from datetime import date, datetime
import unittest

from integrated_replay import check_mart


class TestReconciliation(unittest.TestCase):
    def test_right_total_wrong_day_fails(self):
        stamp = datetime(2026, 11, 23, 6)
        rows = [(1,"sale-1","ord-1","sale",6500,stamp), (2,"sale-2","ord-2","sale",4500,stamp),
                (3,"sale-1","ord-1","sale",6500,stamp), (4,"refund-1","ord-1","refund",1500,stamp)]
        events = sorted([(*r[1:], r[0]) for r in (rows[0], rows[1], rows[3])])
        check_mart((events, [(date(2026, 11, 23), 11000, 1500, 9500, 3)]), rows, 4)
        with self.assertRaisesRegex(AssertionError, "mart parity"):
            check_mart((events, [(date(2026, 11, 22), 11000, 1500, 9500, 3)]), rows, 4)
