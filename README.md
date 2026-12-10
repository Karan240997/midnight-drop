# Midnight Drop

A reproducible data engineering incident drill.
Every dataset is synthetic. No paid accounts, credentials, or employer data
are required for the first demo.

## Start here

**[Open the public Incident Desk](https://midnight-drop-incident-desk.saikondapalli24.chatgpt.site)**. No sign-in or cloud account needed to use the browser demo.

| If you have… | Do this |
| --- | --- |
| 2 minutes | Open the [Incident Desk](projects/ticket_drop/console/README.md). Predict what the warehouse should show after the crash, then inspect a captured run. |
| 10 minutes | Reconcile the [Kafka → SQLite → dbt proof](projects/ticket_drop/INTEGRATION.md), then run the reference ledger below. |
| More time | Reproduce the failure in a local runtime and try the independent dbt, Airflow, Delta Lake, and warehouse drills. |

The Incident Desk combines clearly labeled simulated controls and captured
native output. Viewing it does not start a Kafka broker or run a warehouse.

## Replay a ticket sale without inflating revenue

A ticket drop opens at midnight. A consumer restarts, the broker redelivers
orders, and a refund arrives out of event-time order. Can the revenue report
still be trusted?

From the repository root (Python 3.11+, standard library only):

```sh
python projects/ticket_drop/ledger.py
python -m unittest discover -s projects/ticket_drop -v
```

The first run demonstrates the event contract and SQLite reference ledger.
The intentionally wrong sum treats every delivery as a new event: **$160.00**.
The ledger reports **$95.00**, and a full replay changes nothing. The tests
also cover event ID collisions, a refund arriving before its sale, and rollback
of a partially processed batch. This is a local reference implementation,
not a deployed Kafka or Snowflake pipeline.

## Kafka integration: crash between ledger commit and offset commit

[Run the broker-backed drill](projects/ticket_drop/KAFKA.md) to see a real one-partition
consumer crash after its SQLite write. Read the broker offset before and after
restart, then watch a late $30 refund bring the total to **$65.00** exactly once.
This demonstrates at-least-once delivery with an idempotent sink on a disposable
local broker, not production exactly-once delivery.

## Integrated drill: acknowledge before trusting a report

[Run the Kafka → SQLite → dbt walkthrough](projects/ticket_drop/INTEGRATION.md).
At next offset 4 the sink holds $65 while the acknowledged mart still shows
$95. At next offset 6 both show $65, and exact reconciliation checks the
receipt prefix and canonical rows. This is one local partition with a controlled
crash; it is not a deployed warehouse.

The separate [two-partition drill](projects/ticket_drop/PARTITION_REPLAY.md)
also stops a process after the $65 warehouse commit but before publication.
Readers stay on the $95 revision until a fresh verification advances the
pointer; rerunning publication does not advance it again.

## dbt drill: an old refund arrives after the watermark

[Run the dbt and DuckDB drill](projects/ticket_drop/dbt/README.md). The wrong event-time
filter leaves the dashboard at $95. A bounded delivery sequence finds the refund,
and replay converges to $65. A clean full build agrees row for row.

## Airflow drill: protect the dashboard during an unsafe backfill

[Run the Airflow day-replay drill](projects/ticket_drop/airflow/README.md) to stage
a late refund across Chicago's 25-hour fall-back day. When the gate fails, readers
still see $95. Retry makes $65 visible and an older replay cannot replace it.

## Delta Lake drill: the ghost $65

[Run the local Delta recovery drill](projects/ticket_drop/delta/README.md). After a
date correction and a delete, a postimage-only replay leaves **$130** instead of
**$65**. Native change data, a pinned snapshot and a transactional cursor retire
the stale date. No Spark or Databricks workspace is needed for this local drill.

## Warehouse drill: two dashboards report $65

[Run the warehouse reconciliation drill](projects/ticket_drop/warehouse/README.md)
to see a faulty MERGE produce five rows and a corrected MERGE produce three,
with the same distinct IDs and net revenue. DuckDB verified; Snowflake parity
is an explicit optional run against a disposable account.

## Publication drill: the newer build erased a refund

[Run the two-partition SQLite drill](projects/ticket_drop/PUBLICATION.md). Two builds read four receipts each, but only one sees the late refund. The publication transaction keeps $65 visible rather than letting a newer finish time silently restore $95. This local drill is separate from the one-partition broker/dbt replay and hosted demo.

## Interview demo: open the incident desk

[Start with the offline Incident Desk](projects/ticket_drop/console/README.md).
Predict the restart offset, keep the old dashboard visible through a failed
publication, and discover why two $65 reports can disagree. No login required. To stage a
standalone copy for static hosting, run
`python tools/build_incident_desk.py <empty-dir> <public-commit-sha>`.
The build pins its external evidence links to that public revision.

To verify the currently hosted release against its pinned repository snapshot
from a clone, run:

```sh
python tools/verify_incident_desk.py 0832fd9e06533e303bc04292fe69656dd4f10c9d
python -m unittest discover -s tools -v
```

The verifier compares the public HTML and five assets byte for byte, including
the recorded broker capture and its revision-pinned evidence links. A passing
check authenticates the deployed bytes against the supplied commit; it does
not rerun Kafka/dbt or replace browser interaction tests.

## Build sequence

- [x] Synthetic event contract, deterministic incident and reference ledger.
- [x] Kafka: keyed orders, broker-observed offset commits, crash/restart, and replay.
- [ ] Kafka hardening: quarantine routing, schema evolution, and concurrent consumers.
- [x] dbt + DuckDB: bounded incremental merge, late data, and clean-build reconciliation.
- [x] Warehouse reference: equal-total duplicate replay, exact-row gate and atomic cursor.
- [ ] Snowflake: verify native parity, refunds by original sale date, and cost notes.
- [x] Airflow local DAG: DST-safe replay, quality-gated publication, and stale retry rejection.
- [ ] Deployed backfill: manifest discovery, scheduling, freshness, and warehouse integration.
- [x] Local delta-rs: change data, rollback, source replacement and pinned rebuild.
- [ ] Databricks: hosted CDF and Structured Streaming parity.
- [x] Offline interview console: simulated controls, reconciliation reveal, and native test references.

Each change should answer an interview question and include evidence that its
failure case works. Complete a project only after the documented demo runs
end to end. Report integration test results separately from local unit tests.

See [design notes](projects/ticket_drop/README.md) for decisions and limits.

[Native two-partition refund replay](projects/ticket_drop/PARTITION_REPLAY.md): watch SQLite reach $65 while the verified broker cut still publishes $95, then replay the refund and publish $65.
