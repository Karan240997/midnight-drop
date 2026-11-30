from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from deltalake import DeltaTable
from pyarrow import ArrowInvalid

from drill import (CDF, RebuildRequired, StalePlan, apply, feed, fixture, make_plan,
                   move_and_delete, open_store, read_store, seed)


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "table"
        self.store = self.root / "mart.sqlite"

    def test_actual_preimage_and_delete_drive_exact_replacement(self):
        fixture(self.source, self.store)
        original = read_store(self.store)
        move_and_delete(self.source)
        pinned = DeltaTable(self.source, version=2)
        rows = feed(pinned, 1, 2)
        self.assertEqual(
            sorted((r["_commit_version"], r["_change_type"], r["id"], r["day"], r["cents"]) for r in rows),
            [(1, "update_postimage", "real", "B", 6500), (1, "update_preimage", "real", "A", 6500),
             (2, "delete", "test", "B", 3000)],
        )
        plan = make_plan(self.source, self.store)
        self.assertEqual(plan.days, ("A", "B"))
        with self.assertRaisesRegex(RuntimeError, "interruption"):
            apply(self.store, plan, stop_before_cursor=True)
        self.assertEqual(read_store(self.store), original)
        apply(self.store, plan)
        self.assertEqual(read_store(self.store), (plan.end, (("B", 6500),)))
        self.assertEqual(apply(self.store, plan), "already current")
        self.assertEqual(make_plan(self.source, self.store, rebuild=True).rows, plan.rows)

    def test_metadata_only_and_competing_stale_plan(self):
        fixture(self.source, self.store)
        move_and_delete(self.source)
        v2 = make_plan(self.source, self.store)
        DeltaTable(self.source).alter.set_table_properties({"delta.appendOnly": "false"})
        v3 = make_plan(self.source, self.store)
        apply(self.store, v3)
        with self.assertRaises(StalePlan):
            apply(self.store, v2)
        self.assertEqual(read_store(self.store), (v3.end, (("B", 6500),)))
        DeltaTable(self.source).alter.set_table_properties({"delta.logRetentionDuration": "interval 31 days"})
        v4 = make_plan(self.source, self.store)
        self.assertEqual((v4.mode, v4.days, v4.rows), ("metadata only", (), ()))
        apply(self.store, v4)
        self.assertEqual(read_store(self.store), (v4.end, (("B", 6500),)))

    def test_higher_version_at_same_path_is_not_same_source(self):
        fixture(self.source, self.store)
        before = read_store(self.store)
        self.source.rename(self.root/"old")
        seed(self.source, [("replacement", "C", 4200)])
        DeltaTable(self.source).alter.set_table_properties({"delta.appendOnly": "false"})
        self.assertGreater(DeltaTable(self.source).version(), before[0].version)
        with self.assertRaisesRegex(RebuildRequired, "identity changed"):
            make_plan(self.source, self.store)
        self.assertEqual(read_store(self.store), before)
        plan = make_plan(self.source, self.store, rebuild=True)
        apply(self.store, plan)
        self.assertNotEqual(plan.end.identity, before[0].identity)
        self.assertEqual(read_store(self.store), (plan.end, (("C", 4200),)))

    def test_pre_enable_history_not_certified_even_if_reader_returns_rows(self):
        open_store(self.store)
        seed(self.source, [("real", "A", 9500)], enable=False)
        apply(self.store, make_plan(self.source, self.store))
        before = read_store(self.store)
        DeltaTable(self.source).update(new_values={"cents":6500}, predicate="id = 'real'")
        DeltaTable(self.source).alter.set_table_properties({CDF: "true"})
        # The pinned delta-rs version can derive records from file actions here.
        # Do not turn that engine-specific result into a portable CDF promise.
        self.assertEqual(sorted(c["_change_type"] for c in feed(DeltaTable(self.source), 1, 2)),
                         ["delete", "insert"])
        with self.assertRaisesRegex(RebuildRequired, "was not enabled at version 1"):
            make_plan(self.source, self.store)
        self.assertEqual(read_store(self.store), before)
        plan = make_plan(self.source, self.store, rebuild=True)
        apply(self.store, plan)
        self.assertEqual(read_store(self.store), (plan.end, (("A", 6500),)))

    def test_unavailable_change_file_is_not_an_empty_readable_interval(self):
        fixture(self.source, self.store)
        before = read_store(self.store)
        move_and_delete(self.source)
        files = list((self.source / "_change_data").glob("*.parquet"))
        self.assertTrue(files, "fixture must have physical CDF files")
        # only scratch copies of CDF files, not user data or snapshot files
        for file in files:
            file.unlink()
        with self.assertRaises(ArrowInvalid) as failure:
            make_plan(self.source, self.store)
        self.assertIn("_change_data", str(failure.exception))
        self.assertEqual(read_store(self.store), before)
        plan = make_plan(self.source, self.store, rebuild=True)
        apply(self.store, plan)
        self.assertEqual(read_store(self.store), (plan.end, (("B", 6500),)))


if __name__ == "__main__":
    unittest.main()
