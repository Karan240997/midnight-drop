"""Reproducible local warehouse rehearsal. Never run this on production data."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import duckdb

PROJECT = Path(__file__).resolve().parent
SALES_AND_FIRST_REFUND = [
    (1, "sale-1", "ord-1", "sale", 6500, "2026-11-23 06:00:01"),
    (2, "sale-2", "ord-2", "sale", 4500, "2026-11-23 06:00:05"),
    (3, "sale-1", "ord-1", "sale", 6500, "2026-11-23 06:00:01"),
    (4, "refund-1", "ord-1", "refund", 1500, "2026-11-23 06:00:03"),
]
REFUND = (5, "refund-2", "ord-2", "refund", 3000, "2026-11-23 05:59:59")
REPLAY = (6, *REFUND[1:])


def require(condition, detail):
    if not condition:
        raise AssertionError(detail)


def setup(path, rows):
    with duckdb.connect(str(path)) as db:
        db.execute("""create schema raw;
        create table raw.arrivals(
            arrival_seq bigint primary key check (arrival_seq > 0),
            event_id varchar not null, order_id varchar not null,
            kind varchar not null check (kind in ('sale', 'refund')),
            cents integer not null check (cents > 0), effective_at timestamp not null
        );
        create table raw.progress(id integer primary key check(id = 1), through_seq bigint not null);
        insert into raw.progress values (1, 0);""")
    append(path, rows)


def append(path, rows):
    # One ordered, committed writer. Publish a batch atomically, with no gaps.
    with duckdb.connect(str(path)) as db:
        first = db.execute("select coalesce(max(arrival_seq), 0) + 1 from raw.arrivals").fetchone()[0]
        require([row[0] for row in rows] == list(range(first, first + len(rows))),
                "Noncontiguous or out-of-order arrival batch")
        db.execute("begin")
        db.executemany("insert into raw.arrivals values (?,?,?,?,?,?)", rows)
        db.execute("commit")


def cursor(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return db.execute("select through_seq from raw.progress").fetchone()[0]


def entry(path, through, *, full=False, before_progress=lambda: None):
    # The demo orchestration is strictly single-runner. No external writers have
    # the project database path. Bounds are fixed before dbt starts.
    before = cursor(path)
    if through < before:
        raise ValueError("Attempt to rewind a committed cursor")
    with duckdb.connect(str(path), read_only=True) as db:
        count, maximum = db.execute("select count(*), max(arrival_seq) from raw.arrivals where arrival_seq <= ?", [through]).fetchone()
        if count != through or (maximum or 0) != through:
            raise ValueError("Arrival manifest is incomplete")
        conflicts = db.execute("""select event_id from raw.arrivals where arrival_seq <= ?
            group by event_id having count(distinct (order_id, kind, cents, effective_at)) > 1""",
            [through]).fetchall()
        if conflicts:
            raise ValueError(f"Conflicting event ids: {conflicts}")
    cmd = [str(Path(sys.executable).with_name("dbt")), "build", "--project-dir", str(PROJECT),
           "--profiles-dir", str(PROJECT), "--no-use-colors",
           "--vars", json.dumps({"after_seq": before, "through_seq": through})]
    if full:
        cmd.append("--full-refresh")
    env = dict(os.environ, MIDNIGHT_DUCKDB=str(path), DBT_SEND_ANONYMOUS_USAGE_STATS="false",
               DBT_TARGET_PATH=str(path.with_suffix(".target")), DBT_LOG_PATH=str(path.with_suffix(".logs")))
    result = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=90)
    if result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    status = [line for line in result.stdout.splitlines() if "PASS=" in line and "TOTAL=" in line]
    require(len(status) == 1, result.stdout)
    print(f"dbt build through {through}, prior checkpoint {before}: {status[0].split('Done. ')[-1]}", flush=True)
    before_progress()
    with duckdb.connect(str(path)) as db:
        moved = db.execute("update raw.progress set through_seq=? where id=1 and through_seq=? returning through_seq",
                           [through, before]).fetchone()
        require(moved == (through,), "Concurrent progress update")
    return state(path)


def state(path):
    with duckdb.connect(str(path), read_only=True) as db:
        events = db.execute("select * from demo.canonical_events order by event_id").fetchall()
        daily = db.execute("select * from demo.daily_revenue order by effective_date_utc").fetchall()
    return events, daily


class InterruptedPublication(Exception):
    pass


def interrupt():
    raise InterruptedPublication


def demo():
    with TemporaryDirectory(prefix="midnight-dbt-") as work:
        path = Path(work) / "midnight.duckdb"
        setup(path, SALES_AND_FIRST_REFUND)
        before = entry(path, 4)
        require(len(before[0]) == 3 and before[1][0][1:] == (11000, 1500, 9500, 3),
                f"Incorrect original ledger: {before}")
        print("Original: gross $110, refunds $15, net $95")
        append(path, [REFUND])
        with duckdb.connect(str(path), read_only=True) as db:
            picked = db.execute("""select count(*) from raw.arrivals
                where arrival_seq = 5 and effective_at > (select max(effective_at) from demo.canonical_events)""").fetchone()
        require(picked == (0,), "Fixture does not expose the event-time watermark bug")
        print("Broken event-time watermark: captured 0 late rows, would remain at $95")
        try:
            entry(path, 5, before_progress=interrupt)
        except InterruptedPublication:
            require(cursor(path) == 4 and state(path)[1][0][1:] == (11000, 4500, 6500, 4),
                    "Publication/control crash did not reach the intended boundary")
        else:
            raise AssertionError("Expected simulated interruption")
        after = entry(path, 5)
        require(len(after[0]) == 4 and after[1][0][1:] == (11000, 4500, 6500, 4),
                f"Incorrect ledgers after late refund/restart: {after}")
        print("Late arrival and interrupted-publication retry: gross $110, refunds $45, net $65")
        append(path, [REPLAY])
        require(entry(path, 6) == after and cursor(path) == 6, "Duplicate-only arrival did not safely advance")
        require(entry(path, 6) == after and cursor(path) == 6, "Empty rerun changed results")
        print("Duplicate at sequence 6 and empty replay: exact rows unchanged, net $65")
        fresh = Path(work) / "fresh.duckdb"
        setup(fresh, [*SALES_AND_FIRST_REFUND, REFUND, REPLAY])
        require(entry(fresh, 6, full=True) == after, "Clean full-refresh parity failed")
        print("Clean full refresh: exactly the same event rows and aggregate")
        conflict = (7, *REFUND[1:4], 2999, REFUND[5])
        append(path, [conflict])
        try:
            entry(path, 7)
        except ValueError as error:
            require("Conflicting event ids" in str(error), error)
        else:
            raise AssertionError("Conflicting payload incorrectly accepted")
        require(cursor(path) == 6 and state(path) == after, "Conflicting payload advanced progress or changed rows")
        print("Conflicting payload refused before write; cursor and tables unchanged")


if __name__ == "__main__":
    demo()
