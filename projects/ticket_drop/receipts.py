"""The sink effect and receipt are one SQLite transaction; Kafka ACK is separate."""
import base64
from dataclasses import asdict, dataclass
import hashlib
import json
import sqlite3

from ledger import Collision, Event, apply_event


@dataclass(frozen=True)
class Receipt:
    topic: str
    partition: int
    offset: int
    key: bytes
    value: bytes

    def event(self):
        event = Event(**json.loads(self.value))
        event.validate()
        if self.key != event.order_id.encode():
            raise ValueError("record key differs from order ID")
        return event


def init_receipts(db):
    db.execute("""create table if not exists transport_receipt (
      topic text not null, partition_id integer not null check(partition_id >= 0),
      offset_id integer not null check(offset_id >= 0),
      message_key blob not null, message_value blob not null,
      primary key(topic, partition_id, offset_id))""")


def record(db, topic, partition, offset, key, value):
    receipt = Receipt(topic, partition, offset, key, value)
    event = receipt.event()
    with db:
        db.execute("""insert into transport_receipt values (?, ?, ?, ?, ?)
                      on conflict(topic, partition_id, offset_id) do nothing""",
                   (topic, partition, offset, key, value))
        stored = db.execute("""select message_key, message_value from transport_receipt
                              where topic=? and partition_id=? and offset_id=?""",
                            (topic, partition, offset)).fetchone()
        if stored != (key, value):
            raise Collision("transport coordinate has a different record")
        return apply_event(db, event)



def acknowledged_offsets(topic, partitions, results):
    """Validate a frozen consumer-group readback before using it as a frontier.

    A commit response and an independent committed-offset read are not
    interchangeable. Uninitialized offsets and ambiguous evidence fail closed.
    """
    expected = frozenset(partitions)
    if not expected or any(type(partition) is not int or partition < 0 for partition in expected):
        raise ValueError("invalid expected partition set")
    observed = {}
    for result in results:
        partition, offset = result.partition, result.offset
        if (result.error is not None or result.topic != topic
                or type(partition) is not int or partition not in expected
                or partition in observed or type(offset) is not int or offset < 0):
            raise ValueError("invalid committed-offset readback")
        observed[partition] = offset
    if observed.keys() != expected:
        raise ValueError("incomplete committed-offset readback")
    return observed


def prefix(db, topic, frontier):
    if type(frontier) is not int or frontier < 0:
        raise ValueError("frontier must be nonnegative")
    # One SELECT = one SQLite read snapshot. Broker is paused by the harness.
    rows = tuple(Receipt(*row) for row in db.execute("""select * from transport_receipt
                 where topic=? and partition_id=0 and offset_id < ? order by offset_id""",
                 (topic, frontier)))
    if len(rows) != frontier or any(row.offset != i for i, row in enumerate(rows)):
        raise ValueError("single-partition acknowledged prefix has a gap")
    return rows


def manifest(rows):
    def encoded(row):
        return dict(asdict(row), key=base64.b64encode(row.key).decode(),
                    value=base64.b64encode(row.value).decode())
    content = json.dumps([encoded(row) for row in rows], sort_keys=True, separators=(",", ":")).encode()
    return content, hashlib.sha256(content).hexdigest()
