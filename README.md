# Midnight Drop

A reproducible data engineering incident drill.
Every dataset is synthetic. No paid accounts, credentials, or employer data
are required for the first demo.

## Midnight Drop: replay a ticket sale without inflating revenue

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

## Build sequence

- [x] Synthetic event contract, deterministic incident and reference ledger.
- [ ] Kafka: keyed orders, offsets, replay, dead-letter policy, local integration test.
- [ ] dbt and Snowflake: raw/staging/mart, original-sale attribution, reconciliation, cost notes.
- [ ] Airflow: interval-based backfill, rerun safety and freshness checks.
- [ ] Databricks: Delta streaming replay and checkpoint comparison against the reference.
- [ ] Interview demo: one-command startup, visible lag/late events/revenue, fault toggles, runbook.

Each change should answer an interview question and include evidence that its
failure case works. Complete a project only after the documented demo runs
end to end. Report integration test results separately from local unit tests.

See [design notes](projects/ticket_drop/README.md) for decisions and limits.
