"""Real delta-rs CDF, with an atomic local serving mart and applied-version fence."""
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from deltalake import DeltaTable, write_deltalake
import pyarrow as pa

CDF = "delta.enableChangeDataFeed"
CHANGE_TYPES = {"insert", "delete", "update_preimage", "update_postimage"}


class RebuildRequired(RuntimeError):
    """A version cursor is not a safe continuation for this source."""


class StalePlan(RuntimeError):
    """Another publication moved the cursor after this candidate was prepared."""


@dataclass(frozen=True)
class Cursor:
    identity: str
    version: int


@dataclass(frozen=True)
class Plan:
    prior: Cursor | None
    end: Cursor
    mode: str
    days: tuple[str, ...]
    rows: tuple[tuple[str, int], ...]


def open_store(path):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
          CREATE TABLE IF NOT EXISTS applied (
            singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
            identity TEXT NOT NULL, version INTEGER NOT NULL
          );
          CREATE TABLE IF NOT EXISTS mart (
            day TEXT PRIMARY KEY NOT NULL, cents INTEGER NOT NULL
          );
        """)


def state(db):
    current = db.execute("SELECT identity,version FROM applied WHERE singleton=1").fetchone()
    return Cursor(*current) if current else None


def read_store(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("BEGIN")
        return state(db), tuple(db.execute("SELECT day,cents FROM mart ORDER BY day"))


def aggregate(rows, days=None):
    totals = Counter()
    ids = set()
    for row in rows:
        event_id, day, cents = row["id"], row["day"], row["cents"]
        if not event_id or event_id in ids or not day or type(cents) is not int:
            raise ValueError("unexpected null, duplicate key or non-integer cents")
        ids.add(event_id)
        if days is None or day in days:
            totals[day] += cents
    return tuple(sorted(totals.items()))


def feed(source, first, end):
    return pa.table(source.load_cdf(starting_version=first, ending_version=end)).to_pylist()


def make_plan(path, store, *, rebuild=False):
    prior, _ = read_store(store)
    head = DeltaTable(path)
    end = Cursor(head.metadata().id, head.version())
    pinned = DeltaTable(path, version=end.version)
    if pinned.metadata().id != end.identity:
        raise RebuildRequired("source identity changed while pinning snapshot")
    if rebuild or prior is None:
        return Plan(prior, end, "rebuild", (), aggregate(pinned.to_pyarrow_table(engine="datafusion").to_pylist()))
    if prior.identity != end.identity or prior.version > end.version:
        raise RebuildRequired("source identity changed or history regressed")
    if prior == end:
        return Plan(prior, end, "already current", (), ())
    # A readable response is not evidence the interval had CDF enabled.
    # Local drill checks metadata every version; real ingestion needs a retained
    # enablement horizon / recorded schema and protocol boundaries.
    start = prior.version + 1
    for v in range(start, end.version + 1):
        snapshot = DeltaTable(path, version=v)
        if snapshot.metadata().id != end.identity:
            raise RebuildRequired("source identity changed while inspecting history")
        if snapshot.metadata().configuration.get(CDF) != "true":
            raise RebuildRequired(f"CDF was not enabled at version {v}")
    changes = feed(pinned, start, end.version)
    if any(c["_change_type"] not in CHANGE_TYPES or not c["day"] or
           not start <= c["_commit_version"] <= end.version for c in changes):
        raise RuntimeError("unexpected change-feed record")
    days = tuple(sorted({c["day"] for c in changes}))
    rows = aggregate(pinned.to_pyarrow_table(engine="datafusion").to_pylist(), set(days)) if days else ()
    return Plan(prior, end, "replace dates" if days else "metadata only", days, rows)


def apply(store, plan, *, stop_before_cursor=False):
    with closing(sqlite3.connect(store)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        existing = state(db)
        if existing == plan.end:
            return "already current"
        if existing != plan.prior:
            raise StalePlan("applied version changed since planning")
        if plan.mode == "rebuild":
            db.execute("DELETE FROM mart")
        elif plan.days:
            db.executemany("DELETE FROM mart WHERE day=?", [(d,) for d in plan.days])
        db.executemany("INSERT INTO mart VALUES (?,?)", plan.rows)
        if stop_before_cursor:
            raise RuntimeError("injected interruption before cursor commit")
        db.execute("""
          INSERT INTO applied VALUES (1,?,?)
          ON CONFLICT(singleton) DO UPDATE SET identity=excluded.identity,version=excluded.version
        """, (plan.end.identity, plan.end.version))
    return plan.mode


def seed(path, rows, enable=True):
    ids, days, cents = zip(*rows)
    write_deltalake(path, pa.table({"id": ids, "day": days, "cents": cents}),
                    configuration={CDF: "true"} if enable else {})


def fixture(path, store):
    open_store(store)
    seed(path, [("real", "A", 6500), ("test", "B", 3000)])
    apply(store, make_plan(path, store))


def move_and_delete(path):
    DeltaTable(path).update(new_values={"day": "B"}, predicate="id = 'real'")
    DeltaTable(path).delete(predicate="id = 'test'")


def require(value, message):
    if not value:
        raise RuntimeError(message)


def main():
    with TemporaryDirectory(prefix="midnight-delta-") as tmp:
        path, store = Path(tmp)/"source", Path(tmp)/"serving.sqlite"
        fixture(path, store)
        print("v0: day A $65 + day B $30 = $95")
        move_and_delete(path)
        plan = make_plan(path, store)
        changes = feed(DeltaTable(path, version=2), 1, 2)
        print("Native CDF:", sorted((c["_commit_version"], c["_change_type"], c["day"]) for c in changes))
        postimage_only = {"A": 6500, **dict(plan.rows)}
        print(f"Wrong (postimage only): ${sum(postimage_only.values())/100:.2f}; stale day A remains")
        try:
            apply(store, plan, stop_before_cursor=True)
        except RuntimeError as exc:
            if str(exc) != "injected interruption before cursor commit":
                raise
        require(read_store(store)[1] == (("A", 6500), ("B", 3000)), "rollback lost original mart")
        apply(store, plan)
        expected = (("B", 6500),)
        require(read_store(store) == (plan.end, expected), "v2 serving mismatch")
        require(apply(store, plan) == "already current", "identical retry was not a no-op")
        require(make_plan(path, store, rebuild=True).rows == expected, "full build parity failed")
        print("Pinned v2, days A and B replaced: A removed, B $65; retry and full rebuild agree.")
        DeltaTable(path).alter.set_table_properties({"delta.appendOnly": "false"})
        require(apply(store, make_plan(path, store)) == "metadata only", "empty readable CDF rejected")
        print("Metadata-only v3: advanced the cursor without changing revenue.")


if __name__ == "__main__":
    main()
