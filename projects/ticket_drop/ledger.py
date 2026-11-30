"""Deterministic synthetic event replay. All amounts are integer USD cents."""
import json
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Iterable


@dataclass(frozen=True)
class Event:
    event_id: str
    order_id: str
    kind: str
    cents: int
    event_time: str

    def validate(self) -> None:
        if not all(isinstance(s, str) and s.strip() for s in (self.event_id, self.order_id)):
            raise ValueError("event_id and order_id must be nonempty strings")
        if self.kind not in ("sale", "refund"):
            raise ValueError("unknown event kind")
        if type(self.cents) is not int or not 0 < self.cents <= 100_000_000:
            raise ValueError("cents must be a positive bounded integer")
        if not self.event_time.endswith("Z"):
            raise ValueError("event time must be stated in UTC with Z")
        datetime.strptime(self.event_time, "%Y-%m-%dT%H:%M:%SZ")


class Collision(ValueError):
    """The same business event ID named different payloads."""


def init(db: sqlite3.Connection) -> None:
    db.execute("""CREATE TABLE IF NOT EXISTS event (
        id TEXT PRIMARY KEY, order_id TEXT NOT NULL, kind TEXT NOT NULL,
        cents INTEGER NOT NULL, event_time TEXT NOT NULL, payload TEXT NOT NULL
    )""")


def apply_event(db: sqlite3.Connection, e: Event) -> int:
    """Apply one event inside a transaction owned by the caller."""
    e.validate()
    payload = json.dumps(asdict(e), sort_keys=True, separators=(",", ":"))
    cur = db.execute(
        "INSERT INTO event VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO NOTHING",
        (e.event_id, e.order_id, e.kind, e.cents, e.event_time, payload),
    )
    if cur.rowcount:
        return 1
    if db.execute("SELECT payload FROM event WHERE id = ?", (e.event_id,)).fetchone()[0] != payload:
        raise Collision(f"conflicting event ID: {e.event_id}")
    return 0


def ingest(db: sqlite3.Connection, events: Iterable[Event]) -> int:
    with db:
        return sum(apply_event(db, e) for e in events)


def snapshot(db: sqlite3.Connection) -> dict[str, int]:
    count, net = db.execute("""SELECT COUNT(*), COALESCE(SUM(
        CASE kind WHEN 'sale' THEN cents ELSE -cents END), 0) FROM event""").fetchone()
    unresolved = db.execute("""SELECT COUNT(DISTINCT r.order_id) FROM event r
        WHERE r.kind = 'refund' AND NOT EXISTS
        (SELECT 1 FROM event s WHERE s.order_id = r.order_id AND s.kind = 'sale')""").fetchone()[0]
    return {"unique_events": count, "net_cents": net, "unresolved_refund_orders": unresolved}


def incident() -> list[Event]:
    first = Event("sale-1", "ord-1", "sale", 6500, "2026-11-23T06:00:01Z")
    second = Event("sale-2", "ord-2", "sale", 4500, "2026-11-23T06:00:05Z")
    late = Event("refund-1", "ord-1", "refund", 1500, "2026-11-23T06:00:03Z")
    return [first, second, first, late]


def main() -> None:
    arrivals = incident()
    with sqlite3.connect(":memory:") as db:
        init(db)
        naive = sum(e.cents if e.kind == "sale" else -e.cents for e in arrivals)
        print(f"Naive delivery sum: ${naive / 100:,.2f}")
        print(f"Accepted on first pass: {ingest(db, arrivals)}")
        print("Ledger:", snapshot(db))
        print(f"New rows on full replay: {ingest(db, arrivals)}")
        print("After replay:", snapshot(db))


if __name__ == "__main__":
    main()
