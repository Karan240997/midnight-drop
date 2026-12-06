"""Publish immutable, verified dense receipt snapshots without partition rollback."""

from contextlib import closing
from dataclasses import asdict
import hashlib
import json
import sqlite3

from ledger import init as init_ledger, ingest
from receipts import Receipt, manifest


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def dense_receipts(db, topic, next_offsets):
    """Rebuild from one sink snapshot. Only this nontransactional fixture is dense."""
    if not topic or not next_offsets or any(
        type(p) is not int or p < 0 or type(n) is not int or n < 0
        for p, n in next_offsets.items()
    ):
        raise ValueError("invalid source identity or offsets")
    pieces = sorted(next_offsets.items())
    clauses = " OR ".join("(partition_id=? AND offset_id < ?)" for _ in pieces)
    values = [value for pair in pieces for value in pair]
    receipts = tuple(Receipt(*r) for r in db.execute(
        "SELECT topic, partition_id, offset_id, message_key, message_value"
        " FROM transport_receipt WHERE topic=? AND (" + clauses + ")"
        " ORDER BY partition_id, offset_id",
        (topic, *values),
    ))
    if len(receipts) != sum(next_offsets.values()):
        raise ValueError("missing dense receipt")
    if any(row.partition != p or row.offset != n for row, (p, n) in zip(
        receipts, ((p, i) for p, n in pieces for i in range(n)), strict=True
    )):
        raise ValueError("invalid dense receipt coordinates")
    return receipts


def build(db, topic, generation, next_offsets):
    if not generation:
        raise ValueError("invalid source generation")
    receipts = dense_receipts(db, topic, next_offsets)
    pieces = sorted(next_offsets.items())
    with closing(sqlite3.connect(":memory:")) as scratch:
        init_ledger(scratch)
        ingest(scratch, (r.event() for r in receipts))
        events = [json.loads(r[0]) for r in scratch.execute("SELECT payload FROM event ORDER BY id")]
        days = list(scratch.execute(
            """SELECT substr(event_time, 1, 10) AS day,
                      sum(CASE kind WHEN 'sale' THEN cents ELSE -cents END), count(*)
               FROM event GROUP BY day ORDER BY day"""
        ))
    output = {"events": events, "daily_net_and_count": days}
    return _encode({
        "schema": 1, "topic": topic, "generation": generation, "frontier": pieces,
        "receipt_count": len(receipts), "receipts_sha256": manifest(receipts)[1],
        "output_sha256": hashlib.sha256(_encode(output)).hexdigest(), "output": output,
    })


def init_publication(db):
    db.execute("""CREATE TABLE IF NOT EXISTS published (
        singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
        revision INTEGER NOT NULL, manifest BLOB NOT NULL
    )""")


def read(db):
    return db.execute("SELECT revision, manifest FROM published WHERE singleton=1").fetchone()


def publish(db, candidate, expected_revision):
    """Publish a trusted local build. Atomically recheck against the visible head."""
    proposed = json.loads(candidate)
    db.execute("BEGIN IMMEDIATE")
    try:
        current = read(db)
        revision = current[0] if current else 0
        if revision != expected_revision:
            result = "stale_revision"
        elif current:
            old = json.loads(current[1])
            previous, frontier = dict(old["frontier"]), dict(proposed["frontier"])
            if any(old[k] != proposed[k] for k in ("schema", "topic", "generation")) or previous.keys() != frontier.keys():
                result = "incompatible_source"
            elif any(frontier[p] < n for p, n in previous.items()):
                result = "regressed_frontier"
            elif frontier == previous:
                result = "unchanged" if candidate == current[1] else "conflicting_manifest"
            else:
                result = "published"
        else:
            result = "published"
        if result == "published":
            db.execute("""INSERT INTO published VALUES (1, ?, ?)
                          ON CONFLICT(singleton) DO UPDATE SET
                          revision=excluded.revision, manifest=excluded.manifest""",
                       (revision + 1, candidate))
        db.commit()
        return result
    except BaseException:
        db.rollback()
        raise


def fixture(db, *, reverse=False):
    """Stand-in for five durable broker receipts; does not contact a broker."""
    from ledger import Event
    from receipts import init_receipts, record

    init_ledger(db)
    init_receipts(db)
    day = "2026-11-30T23:00:00Z"
    sale_b = Event("sale-b", "order-b", "sale", 1000, day)
    rows = [
        (0, 0, Event("sale-a", "order-a", "sale", 10000, day)),
        (0, 1, Event("refund-a-1", "order-a", "refund", 1500, day)),
        (0, 2, Event("refund-a-2", "order-a", "refund", 3000, day)),
        (1, 0, sale_b),
        (1, 1, sale_b),
    ]
    for p, offset, event in reversed(rows) if reverse else rows:
        record(db, "tickets", p, offset, event.order_id.encode(), _encode(asdict(event)))


def main():
    with closing(sqlite3.connect(":memory:")) as db:
        fixture(db)
        init_publication(db)
        for p, q in [(2, 1), (3, 1), (2, 2), (3, 2)]:
            candidate = build(db, "tickets", "demo-v1", {0: p, 1: q})
            values = json.loads(candidate)
            current = read(db)
            result = publish(db, candidate, current[0] if current else 0)
            current = json.loads(read(db)[1])
            print(json.dumps({
                "frontier": [p, q], "receipts": values["receipt_count"],
                "candidate_net_cents": values["output"]["daily_net_and_count"][0][1],
                "publication": result, "visible_net_cents": current["output"]["daily_net_and_count"][0][1],
            }, sort_keys=True))


if __name__ == "__main__":
    main()
