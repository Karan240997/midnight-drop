# Midnight Drop | The Late Refund
A dbt Core + DuckDB warehouse exercise. Same synthetic events as the Kafka crash drill, but a different failure: a warehouse can receive the right record and silently miss it if it follows business event time instead of committed arrival order.

## Run the drill
Use Python 3.12. Package installation uses PyPI; the demo itself needs no network, credentials, hosted execution, or Kafka broker. It works in an isolated, disposable temporary directory.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -u demo.py
```

The Python entry point loads fixture rows with DuckDB and invokes real `dbt build` for each step. It fails on any unexpected row, total, checkpoint, or dbt test outcome. Use an isolated environment to keep these pinned packages separate from Airflow or Snowflake extensions.

| Phase | Canonical events | Gross | Refunds | Net |
|---|---:|---:|---:|---:|
| Initial delivery (including a duplicate sale) | 3 | $110 | $15 | $95 |
| Wrong filter: compare new effective time to current maximum | 3 | $110 | $15 | $95 |
| Late but newly arrived refund, via committed sequence | 4 | $110 | $45 | $65 |
| Duplicate refund at new arrival sequence; then empty replay | 4 | $110 | $45 | $65 |
| Clean full refresh, same bounded input | 4 | $110 | $45 | $65 |

## Walkthrough
1. Ask the interviewer: **The refund happened before the latest event in the table, but arrived today. Which clock should determine inclusion?**
2. `raw.arrivals` keeps each delivery with a globally contiguous, serially assigned committed `arrival_seq`. Each run has a fixed upper bound. This is **not** a Kafka offset shared across partitions.
3. The runner checks sequence completeness and rejects any event ID with multiple business payloads before dbt writes. `canonical_events` uses dbt's keyed MERGE and chooses the earliest source arrival for changed event IDs. That preserves first-seen lineage across replays. Unique and non-null dbt tests independently verify key properties.
4. `daily_revenue` is a UTC refund-effective-date view, with original-sale-date attribution deliberately out of scope. These cents are an illustrative ledger balance, not payment settlement.
5. A simulated interruption after the dbt write but before progress recording leaves the serving state at $65 and the checkpoint at the old bound. Restarting merges the same business event and converges. A duplicate-only batch still advances the checkpoint. The repeat does not generate another refund.
6. A separate clean database receives the same source history, runs `--full-refresh`, and compares **all canonical and daily rows**, not just the total. A conflicting later delivery leaves the original cursor and serving rows unchanged.

## Scope and tradeoffs
This is a one-writer, one-runner fixture. Model writes and progress recording are intentionally separate; retry convergence, not atomic publication across dbt models, protects this drill. Do not launch overlapping runners on the same database; production would need an orchestrator lease or atomic checkpoint plus publication. Preflight checks and historical first-arrival lookup intentionally scan the bounded history here. Production needs indexed/partitioned key state or per-batch conflict validation against immutable canonical payloads. For scalable partitioned consumption, use per-partition offsets or a centrally serialized *commit-visibility* sequence.

The Kafka drill is a separately tested transport scenario. This harness does not run Kafka-to-dbt ingestion, Airflow, Snowflake, or Databricks. Native DuckDB results do not establish Snowflake SQL parity, warehouse costs, or concurrency safety. A subsequent Snowflake integration needs duplicate-source MERGE validation and an independent end-to-end data test.
