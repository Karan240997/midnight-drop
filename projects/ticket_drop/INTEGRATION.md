# Kafka → SQLite → dbt replay proof

**Question:** The sink says $65. Can Finance use it yet? Not from the sink
alone. The last Kafka acknowledgment determines the eligible receipt prefix
for this drill.

Use Python 3.12, Java 21 and Apache Kafka 4.4.0. From this folder, activate a
fresh Python virtual environment and install the existing locks:

```sh
python -m pip install -r dbt/requirements.python312.lock -r requirements-kafka.txt
python -m unittest -v test_ledger test_receipts
python -m unittest discover -s dbt/tests_python -v
python integrated_replay.py /path/to/kafka_2.13-4.4.0
```

The script starts an isolated loopback broker, uses a synthetic fixture and
cleans up the temporary directories. Use assertions enabled. No cloud
account or paid resources needed.

| Broker next offset | SQLite net | Imported receipts | dbt canonical events | UTC-day net |
| --- | ---: | ---: | ---: | ---: |
| 4 (consumer crashed before acknowledging the refund at 4) | $65 | 4 | 3 | $95 |
| 6 (refund was replayed and later redelivered at a different offset) | $65 | 6 | 4 | $65 |

The sink stores intact record key/value bytes by topic, partition and offset
in the same transaction as the business ledger write. Exact same-coordinate
replay is safe; different bytes at one coordinate or a different business
payload at the same business ID fail. A missing transport coordinate fails
even when its business event was a duplicate. The controlled harness stops
consumption at each observation so the Kafka acknowledgment does not move
during the SQLite read. The independent group readback must return exactly
one entry for every expected topic-partition, with a nonnegative next offset
and no entry error. Missing, duplicate, wrong-topic and uninitialized
readbacks fail closed. This guard does not make the Kafka and SQLite reads
atomic; the fixture still freezes the consumer. It hashes the ordered receipts and imports their
parsed projection, comparing every typed landing row and canonical row, not
only aggregate revenue. Empty incremental replay and clean full refresh must
produce the exact same dated mart result. A deliberately wrong UTC day fails
even when net revenue matches.

**Limits:** only one contiguous partition, one broker and one test writer.
The demo maps offset + 1 to the dbt arrival sequence; general Kafka logs
need per-partition progress and should not assume numerically dense offsets.
Existing dbt mart uses UTC, not Chicago business days. The acknowledgment
and SQLite transaction are still separate. This is a local manifest/warehouse
verification, not a transactional serving dashboard, production pipeline,
Snowflake/Databricks deployment, or a throughput benchmark. The browser controls do not run any engine: the incident simulator is
illustrative and the broker-backed panel displays a static capture of this
actual run. The generated artifact is deliberately deterministic and contains
only synthetic counts, measured net values and the two raw-receipt digests.
It is not cryptographically signed or independent attestation.

## Refresh or verify the browser capture

After the four dbt invocations and exact-row assertions pass, regenerate
or compare the committed capture with:

```sh
python integrated_replay.py /path/to/kafka_2.13-4.4.0 --write-evidence console/native-capture.js
python integrated_replay.py /path/to/kafka_2.13-4.4.0 --check-evidence console/native-capture.js
node --test console/*.test.js
```

The second command returns nonzero if a fresh run differs byte for byte.
The Node check rejects schema, counts, date, ordering and consistency
regressions without requiring Kafka. It does not prove provenance by itself.
