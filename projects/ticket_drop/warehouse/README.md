# Midnight Drop | Two dashboards say $65. Which is wrong?

In this warehouse drill, a replay duplicates a $30 sale and its matching refund. The duplicated transactions cancel: net stays **$65**. Ask the interviewer what else they would reconcile before letting Finance use the result.

## Run the offline drill

Python 3.12. Install in a separate environment from dbt or Airflow. Once DuckDB is installed this does not need internet, a trial or a password.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-local.txt
python replay.py
python -m unittest -v test_replay
```

| Step | IDs in the published ledger | Rows | Net | Applied sequence |
|---|---|---:|---:|---:|
| Initial sales, including duplicate delivery | sale-30, sale-65 | 2 | $95 | 3 |
| Late refund, interruption after the MERGE | sale-30, sale-65 | 2 | $95 | 3 |
| Retry the frozen manifest | refund-30, sale-30, sale-65 | 3 | $65 | 4 |
| Redeliver sale and refund | refund-30, sale-30, sale-65 | 3 | $65 | 6 |
| Reject same refund ID with changed cents | refund-30, sale-30, sale-65 | 3 | $65 | 6 |
| **Separate broken MERGE into empty scratch table** | refund-30 × 2, sale-30 × 2, sale-65 | **5** | **$65** | none |

The broken path has $125 gross and $60 refunded; the correct one has $95 gross and $30 refunded. Even DISTINCT IDs agree. Reconcile row multiplicity, every immutable business field and the watermark before publishing.

## Read the code in this order

1. `manifest()`: freeze sequence bounds and a digest of landed records. Validate a contiguous prefix segment and reject a changed manifest. This is a globally ordered synthetic landing sequence, not a per-partition Kafka offset.
2. `publish()` preflight: check existing keys and the entire immutable payload (ID, kind, integer cents, UTC effective time). Two deliveries of one ID with different values are a collision, not a tie for a window function to resolve.
3. `MERGE`: after validation, select one source row per business key. An insert-only MERGE can copy every unmatched duplicate without that step. Validate the exact target before updating the one-row progress fence.
4. `COMMIT`: make ledger and cursor changes in one DML transaction. An injected failure after MERGE rolls back everything. DDL is kept outside; a statement error is not a substitute for rolling back the whole transaction.

## Optional Snowflake parity check (not yet verified)

Only use an authorized disposable dev database/schema and existing low-cost warehouse. Warehouse queries can consume credits. This program never requests credentials and never creates a warehouse. Prepare a named Snowflake connector profile locally, with the intended account, role, database, schema and warehouse. Verify the profile points to a disposable environment, not work or production. Then install `requirements-snowflake.txt` in a separate Python 3.12 environment and run:

```sh
python replay.py --snowflake-profile my_lab_profile
```

The code uses uniquely named session-scoped temporary tables and closes the session at exit. Do not rename the temporary tables to persistent tables. Capture each row count, amount and cursor in the table above before calling Snowflake checked; preserve no credentials in logs. The CLI is designed for a dedicated session with one fixture writer, not shared sessions, crash recovery across separate login sessions, or concurrent production ingestion. Durable reloads would need a persisted manifest store, unique commit semantics and an independently tested writer fence. The DuckDB run verifies the SQL fixture and reference semantics, not Snowflake permissions, costs, driver execution or concurrent-write behavior.

[Snowflake MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge) · [Transactions](https://docs.snowflake.com/en/sql-reference/transactions) · [Connector API](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api)
