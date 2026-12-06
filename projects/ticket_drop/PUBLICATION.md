# A newer build can erase a refund

A Finance reviewer sees $65 after a late $30 refund. Another build finishes
later and offers $95. Both read four Kafka-shaped receipts and their next
offsets even sum to the same number. Neither scalar identifies the snapshot.

From this folder, run `python3 publication.py` and
`python3 -m unittest -v test_publication`. No account or package install is needed.

| Build | Next offsets (partition 0, 1) | Receipts | Canonical events | Candidate net | Visible net after attempt |
| --- | --- | ---: | ---: | ---: | ---: |
| Baseline | (2, 1) | 3 | 3 | $95 | $95 |
| A: sees the refund | (3, 1) | 4 | 4 | $65 | $65 |
| B: sees a duplicate sale | (2, 2) | 4 | 3 | $95 | $65 (rejected) |
| Rebuild at verified source coverage | (3, 2) | 5 | 4 | $65 | $65 |

**Decision:** The local builder rebuilds canonical events and the daily net
from one receipt query. Its manifest binds source generation, partition set,
next-offset vector, ordered receipt digest and canonical output digest. A
SQLite transaction compares the current revision and vector at the same
boundary as the pointer update. Require every partition to be at least as
advanced. Same vector and same bytes is a no-op; changed bytes is a conflict.
The test uses independently opened SQLite connections: both first see the
same revision, A publishes, then B first fails the revision check and next
fails the frontier check. The reader stays on A until the joined rebuild.

**Operator action:** When any partition regresses, keep the published result,
inspect which partition lost coverage, and rebuild from verified source
coverage. Do not combine old marts by adding rows. A bad already-published
snapshot needs an explicit correction and audit decision, not a lower offset
silently authorized by changing the clock.

**Limits:** This drill runs real SQLite with five locally inserted synthetic
receipts. For a separate real-broker test of acknowledgment timing and
exact dbt rows, see the [two-partition replay](PARTITION_REPLAY.md). Neither
changes the hosted demo. It assumes the local builder and fixed source configuration
are trusted and does not authenticate manifests or derive Kafka generation
from cluster metadata. `read_committed` Kafka can skip offsets for transaction
markers or aborted records, so the dense-prefix check here is not a general
Kafka completeness rule. Rebalances, source-identity fencing and transaction
isolation across partitions are separate tests. See the
[Kafka consumer contract](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html).
