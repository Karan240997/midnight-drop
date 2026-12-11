# The refund arrived before a later receipt and became eligible after it

A Kafka message may already have changed the SQLite ledger without being
eligible for the Finance mart. In this drill, an unacknowledged $30 refund
has an earlier durable arrival number than an acknowledged sale duplicate
on another partition. A scalar arrival watermark would skip the refund.

| Frozen broker next offsets (p0, p1) | Included durable arrival numbers | Ledger | dbt and published result |
| --- | --- | ---: | ---: |
| (2, 2), after the refund worker exits before commit | 1, 2, 3, 5 | $65 | $95 |
| (3, 2), after exact-coordinate replay and commit | 1, 2, 3, 4, 5 | $65 | $65 |

Run with local Kafka 4.4.0, Java 21, Python 3.12, and the pinned client and
warehouse dependencies:

```bash
python -m pip install -r requirements-kafka.txt -r dbt/requirements.python312.lock
python partition_replay.py /path/to/kafka_2.13-4.4.0
```

The worker uses explicit partition assignment. It commits SQLite receipt and
business effect together, then exits before acknowledging p0 offset 2. A
second partition acknowledges a duplicate sale. An independent consumer reads
both group offsets once the writers stop. The harness verifies response
completeness, selects exact dense receipts, builds an isolated dbt/DuckDB
mart, checks exact canonical and UTC-day rows, and advances the local
SQLite publication pointer. Replay from the authoritative next offset
does not apply the refund twice. Both dbt builds pass five checks.

A separate SQLite reference projection uses the previous and new next offsets
to apply only newly eligible coordinates. On the first cut it imports four
receipts (three new logical events); on the next cut it imports exactly one:
partition 0, offset 2, the previously unacknowledged refund. Each batch and its
cursor commit in one local transaction. Reopening the database produces the same
canonical rows as the audited full rebuild, and repeating a cut adds nothing.
Unit tests also prove a conflicting event after the refund rolls back both the
refund and the cursor. This projection is not the finance publication pointer.

The second cut also exercises a **separate publication failure**. A fresh
subprocess runs dbt and exits abruptly with code 94 after the DuckDB mart
and its local cursor commit, before any pointer update. Fresh connections
assert that DuckDB has the four canonical events and $65, while the SQLite
pointer still references the exact prior $95 manifest. The parent checks
that broker coverage and manifest bytes still agree before advancing the
pointer; repeating that update is a no-op. The parent is the deterministic
recovery orchestrator, not a daemon restart implementation.

**Operator decision:** Publish only from verified partition coverage. With
the first cut, max(eligible arrival) is 5; looking for arrivals > 5 at the
second cut finds zero, even though arrival 4 just became eligible. For this
proof, dbt uses full refresh and a dense sequence scoped to each cut. It
does not reuse that sequence as a global checkpoint. The reference projection
advances by broker coordinate and trusts the already-validated immutable receipt
prefix; the existing publication gate still reads and checks the full cut.

**Limits:** One loopback broker, synthetic nontransactional input, two
explicitly assigned partitions, and a single writer at each observed cut.
No ownership transfer, transactional offset gaps, persistent
incarnation registry, cross-store atomic snapshot, incremental dbt materialization, or hosted console change is covered. The existing one-partition
[restart and incremental dbt demo](INTEGRATION.md) is separate.
