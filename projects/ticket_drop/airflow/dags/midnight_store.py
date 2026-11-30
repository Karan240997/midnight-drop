"""Local failure lab. All amounts are integer cents; UTC timestamps are canonical."""
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

CHICAGO = ZoneInfo("America/Chicago")
ROWS = (
    (1, "sale-a", "2026-11-01T06:30:00+00:00", 7000),
    (2, "sale-b", "2026-11-01T07:30:00+00:00", 3500),
    (3, "refund-a", "2026-11-01T20:00:00+00:00", -1500),
    (4, "sale-c", "2026-11-02T05:30:00+00:00", 500),
    (5, "refund-b", "2026-11-01T21:00:00+00:00", -3000),
    (6, "sale-next", "2026-11-02T06:00:00+00:00", 1200),
    (7, "sale-a", "2026-11-01T06:30:00+00:00", 7000),
)


def bounds(day):
    return tuple(
        datetime.combine(d, time.min, CHICAGO).astimezone(UTC)
        for d in (day, day + timedelta(days=1))
    )


def day_start(start, end):
    if any(value is None or value.utcoffset() is None for value in (start, end)):
        raise ValueError("A timezone-aware Airflow data interval is required")
    actual = (start.astimezone(UTC), end.astimezone(UTC))
    day = actual[0].astimezone(CHICAGO).date()
    if actual != bounds(day):
        raise ValueError("Expected a full Chicago calendar day, [start, end)")
    return day.isoformat()


def init(path):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS raw(
                seq INTEGER PRIMARY KEY CHECK(seq > 0), event_id TEXT NOT NULL,
                effective_at TEXT NOT NULL, cents INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS revision(
                day TEXT NOT NULL, cutoff INTEGER NOT NULL, cents INTEGER NOT NULL,
                event_count INTEGER NOT NULL, PRIMARY KEY(day, cutoff)
            );
            CREATE TABLE IF NOT EXISTS head(
                day TEXT PRIMARY KEY, cutoff INTEGER NOT NULL,
                FOREIGN KEY(day, cutoff) REFERENCES revision(day, cutoff)
            );
        """)
        db.executemany("INSERT OR IGNORE INTO raw VALUES (?, ?, ?, ?)", ROWS)


def stage(path, start, end, cutoff):
    day = day_start(start, end)
    if type(cutoff) is not int or cutoff < 1:
        raise ValueError("cutoff must be a positive manifest sequence")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        rows = db.execute(
            "SELECT seq, event_id, effective_at, cents FROM raw WHERE seq <= ? ORDER BY seq",
            (cutoff,),
        ).fetchall()
        if len(rows) != cutoff:
            raise ValueError("cutoff must refer to a committed, gap-free input prefix")
        canonical = {}
        for _, event_id, effective_at, cents in rows:
            payload = (effective_at, cents)
            if canonical.setdefault(event_id, payload) != payload:
                raise ValueError(f"conflicting payload for {event_id}")
        low, high = (v.astimezone(UTC).isoformat() for v in (start, end))
        amounts = [cents for ts, cents in canonical.values() if low <= ts < high]
        totals = (sum(amounts), len(amounts))
        db.execute("INSERT OR IGNORE INTO revision VALUES (?, ?, ?, ?)", (day, cutoff, *totals))
        if db.execute("SELECT cents,event_count FROM revision WHERE day=? AND cutoff=?",
                      (day, cutoff)).fetchone() != totals:
            raise ValueError("the same manifest produced a different result")
    return day, cutoff


def publish(path, day, cutoff, *, fail_gate=False):
    if type(fail_gate) is not bool:
        raise ValueError("fail_gate must be a boolean")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("BEGIN IMMEDIATE")
        staged = db.execute("SELECT cents,event_count FROM revision WHERE day=? AND cutoff=?",
                            (day, cutoff)).fetchone()
        if staged is None:
            raise ValueError("no staged revision")
        if fail_gate or staged[0] < 0:
            raise ValueError("publication quality gate rejected staged revision")
        current = db.execute("SELECT cutoff FROM head WHERE day=?", (day,)).fetchone()
        if current is not None:
            if current[0] > cutoff:
                raise ValueError("stale publication would roll back the serving revision")
            if current[0] == cutoff:
                return "already published"
        db.execute("""
            INSERT INTO head VALUES (?, ?)
            ON CONFLICT(day) DO UPDATE SET cutoff=excluded.cutoff
        """, (day, cutoff))
    return "published"


def served(path, day):
    with closing(sqlite3.connect(path)) as db:
        return db.execute("""
            SELECT r.cutoff, r.cents, r.event_count
            FROM head h JOIN revision r USING(day, cutoff) WHERE h.day=?
        """, (day,)).fetchone()
