# Midnight Drop: Kafka crash drill

A ticket sale is written to the ledger, but the consumer exits before Kafka
records the acknowledgement. Observe both stores: the broker redelivers the
record, yet the ledger does not count the sale or refund twice.

## Run it

Use Python 3.12, a patched OpenJDK 21, and the extracted **Apache Kafka 4.4.0
binary distribution** (`kafka_2.13-4.4.0`), not a source archive. Obtain it from
[Apache Kafka](https://kafka.apache.org/downloads/) and verify the archive
against Apache's published SHA-512 before extracting. This drill was verified
on Linux x86_64. It does not require Docker, a hosted Kafka account, or a
pre-existing broker. Both listeners bind to loopback and all emitted events are
synthetic.

From the repository root, point `KAFKA_HOME` to the unpacked binary directory:

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r projects/ticket_drop/requirements-kafka.txt
export KAFKA_HOME=/absolute/path/to/kafka_2.13-4.4.0
python -u projects/ticket_drop/kafka_restart.py "$KAFKA_HOME"
python -m unittest discover -s projects/ticket_drop -v
```

The script needs two free loopback ports, starts and stops only its own broker,
and uses temporary broker and ledger directories. Do not use Python `-O`;
the integration checks are assertions. A successful run exits 0. If a different
process takes a selected port before Kafka binds, rerun the drill.

## What to watch

| Step | Delivered offset | New business rows | Net | Broker's next offset |
| --- | ---: | ---: | ---: | ---: |
| Initial batch, crash after the last write | 0–3 | 3 | $95.00 | 3 |
| Same consumer group restarts | 3 | 0 | $95.00 | 4 |
| Late $30 refund arrives, then crash | 4 | 1 | $65.00 | 4 |
| Same group restarts again | 4 | 0 | $65.00 | 5 |
| Producer sends that refund again | 5 | 0 | $65.00 | 6 |

Offset 2 is also a second delivery of an existing event at a different offset.
The two actual consumer exits return code 77. The harness reads the SQLite
ledger independently, asks Kafka for the group's committed next position, and
verifies that the replacement consumer actually read the same partition and
offset. It tests the failure window rather than inferring it from the final total.

## Explain the design

- **Order ID** keys Kafka records. **Business event ID** deduplicates ledger writes.
  A topic-partition-offset identifies a delivery, not a business event.
- SQLite commits before Kafka's synchronous next-offset commit. If the process
  dies between those writes, the group can replay the same offset safely.
- The independent late refund has an earlier event timestamp than the initial
  events but a later Kafka offset. Neither older event time nor a reused order
  key disqualifies a valid refund.
- The result is **at-least-once delivery with idempotent ledger effects** in this
  fixture. It does not establish broker failover, concurrent group rebalances,
  cross-partition ordering, production security, quarantine behavior, or
  end-to-end exactly-once processing. A conflicting event ID fails closed in the
  starter ledger; routing such failures is a separate milestone.
