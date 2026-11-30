"""One real Kafka partition to SQLite receipts to a dbt/DuckDB mart."""
from contextlib import closing
from datetime import date, datetime
from pathlib import Path
import importlib.util
import sqlite3
import sys
from tempfile import TemporaryDirectory

import duckdb

spec = importlib.util.spec_from_file_location('midnight_dbt_demo', Path(__file__).parent / 'dbt/demo.py')
mart = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mart)
from kafka_restart import run
from ledger import snapshot
from receipts import manifest, prefix


def projected(receipts):
    result = []
    for row in receipts:
        e = row.event()
        effective_at = datetime.strptime(e.event_time, "%Y-%m-%dT%H:%M:%SZ")
        result.append((row.offset + 1, e.event_id, e.order_id, e.kind, e.cents, effective_at))
    return result


def check_mart(state, rows, frontier):
    by_id = {}
    for seq, event_id, order_id, kind, cents, effective_at in rows:
        by_id.setdefault(event_id, (event_id, order_id, kind, cents, effective_at, seq))
    expected_events = sorted(by_id.values())
    gross, refunds, net, count = {4: (11000, 1500, 9500, 3), 6: (11000, 4500, 6500, 4)}[frontier]
    expected_daily = [(date(2026, 11, 23), gross, refunds, net, count)]
    mart.require(state == (expected_events, expected_daily), f"mart parity failed: {state}")


def demo(kafka):
    with TemporaryDirectory(prefix="midnight-handoff-") as work:
        root = Path(work)
        path = root / "incremental.duckdb"
        first = ()
        def boundary(sink, topic, frontier):
            nonlocal first
            with closing(sqlite3.connect(sink)) as reader:
                mart.require(snapshot(reader)["net_cents"] == 6500, "Expected durable refund in live SQLite")
                receipts = prefix(reader, topic, frontier)
            _, digest = manifest(receipts)
            rows = projected(receipts)
            if frontier == 4:
                first = receipts
                mart.setup(path, rows)
            elif frontier == 6:
                mart.require(receipts[:4] == first and receipts[4].value == receipts[5].value,
                             "Changed receipt prefix or missing duplicate")
                mart.append(path, rows[4:])
            else:
                raise ValueError(f"Unexpected broker boundary: {frontier}")
            with duckdb.connect(str(path), read_only=True) as warehouse:
                loaded = warehouse.execute("select * from raw.arrivals order by arrival_seq").fetchall()
            mart.require(loaded == rows, "Landing altered a transport receipt projection")
            result = mart.entry(path, frontier)
            check_mart(result, rows, frontier)
            print(f"INTEGRATED: next offset {frontier}, {len(receipts)} receipts, "
                  f"{len(result[0])} business events, net cents {result[1][0][3]}, manifest sha256 {digest}", flush=True)
            if frontier == 6:
                mart.require(mart.entry(path, 6) == result, "Repeated watermark changed mart")
                fresh = root / "fresh.duckdb"
                mart.setup(fresh, rows)
                mart.require(mart.entry(fresh, 6, full=True) == result, "Clean rebuild changed exact rows")
                print("INTEGRATED: empty replay and clean full refresh match exact event and UTC-day rows", flush=True)
        run(kafka, on_boundary=boundary)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 2:
        raise SystemExit("usage (assertions enabled): python integrated_replay.py KAFKA_HOME")
    demo(Path(sys.argv[1]).resolve())
