"""Transactional SQLite reference for importing an acknowledged broker cut."""
import json

from ledger import apply_event, init as init_ledger


def init_projection(db):
    init_ledger(db)
    db.execute("""CREATE TABLE IF NOT EXISTS projection_cursor (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        topic TEXT NOT NULL, generation TEXT NOT NULL, frontier TEXT NOT NULL
    )""")


def stored_cut(db):
    row = db.execute(
        "SELECT topic, generation, frontier FROM projection_cursor WHERE singleton=1"
    ).fetchone()
    return (row[0], row[1], dict(json.loads(row[2]))) if row else None


def advance(db, topic, generation, frontier, receipts):
    """Apply the newly eligible dense coordinate ranges and advance atomically.

    The caller supplies immutable receipts from a frozen acknowledged cut of a
    nontransactional topic. The old prefix is not revalidated here; the separate
    publication gate still verifies the full cut.
    """
    if not topic or not generation or not frontier or any(
        type(p) is not int or p < 0 or type(n) is not int or n < 0
        for p, n in frontier.items()
    ):
        raise ValueError("invalid source identity or frontier")
    db.execute("BEGIN IMMEDIATE")
    try:
        current = stored_cut(db)
        previous = current[2] if current else dict.fromkeys(frontier, 0)
        if current and (current[:2] != (topic, generation) or previous.keys() != frontier.keys()):
            raise ValueError("incompatible source")
        if any(frontier[p] < n for p, n in previous.items()):
            raise ValueError("frontier regressed")

        pending = []
        for receipt in receipts:
            p, n = receipt.partition, receipt.offset
            if receipt.topic != topic or p not in frontier or not 0 <= n < frontier[p]:
                raise ValueError("receipt outside cut")
            if n >= previous[p]:
                pending.append(receipt)
        pending.sort(key=lambda r: (r.partition, r.offset))
        if len(pending) != sum(frontier[p] - previous[p] for p in frontier):
            raise ValueError("missing or duplicate delta receipt")
        expected = ((p, n) for p in sorted(frontier) for n in range(previous[p], frontier[p]))
        if any((r.partition, r.offset) != coord for r, coord in zip(pending, expected, strict=True)):
            raise ValueError("incorrect delta coordinates")

        inserted = sum(apply_event(db, receipt.event()) for receipt in pending)
        if current is None or frontier != previous:
            db.execute("""INSERT INTO projection_cursor VALUES (1, ?, ?, ?)
                          ON CONFLICT(singleton) DO UPDATE SET frontier=excluded.frontier""",
                       (topic, generation, json.dumps(sorted(frontier.items()))))
        db.commit()
        return len(pending), inserted
    except BaseException:
        db.rollback()
        raise
