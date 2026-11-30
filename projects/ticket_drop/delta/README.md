# Midnight Drop | The ghost $65

**Interview prompt:** A $65 ticket order moves from reporting day A to B, then a $30 test order is removed from B. Why would a dashboard end up at $130 after the correction instead of $65?

Run the real local Delta Lake exercise with Python 3.12. Installation uses PyPI; the demo itself needs no Spark, Java, cloud account or network.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.python312.lock
python drill.py
python -m unittest -v test_drill
```

| Step | Correct serving result |
|---|---|
| Snapshot v0 | A $65 plus B $30 = $95 |
| Native UPDATE moves the $65 to B | Both the old and new dates appear in change data |
| Native DELETE removes the test order | Its old date appears in change data |
| Wrong implementation inspects only new row images | Stale A $65 plus correct B $65 = **$130** |
| Attempted replacement interrupted before cursor commit | Original **$95** stays visible |
| Retry uses both images and deletes, pinned to v2 | A disappears; B **$65**; matches full rebuild |
| Identical replay and readable metadata-only commit | Revenue stays **$65**; metadata advances the cursor |

## How it works

1. **Pin what you consume.** Store both Delta table ID and applied version. Pin the end snapshot, and read the inclusive range `[applied + 1, pinned_end]`. Never substitute last-arrival time for commit versions.
2. **Find all affected dates.** Union dates from inserts, deletes, update preimages and postimages. Recompute those dates from the same pinned snapshot. Delete the old aggregate when its date no longer has rows. Exact key and value comparisons catch errors that a total can hide.
3. **Commit the result and its cursor together.** A SQLite transaction conditionally replaces the scoped mart rows and records the source ID and version. Repeating the same version is a no-op. A plan whose predecessor is no longer current is rejected.
4. **Don't turn unreadable history into a successful no-op.** The tests delete only physical CDF files in a disposable fixture and prove the mart and cursor remain unchanged on failure. An explicit rebuild uses the intact pinned source snapshot. Replacing the table at the same path changes its identity even if its version number increases. The drill also explicitly checks CDF enablement for each required version: delta-rs 1.7.0 can synthesize rows from file actions for the pre-enablement fixture, which does not establish a portable CDF contract.

## What this proves

Verified locally with delta-rs / `deltalake==1.7.0`, real Delta transaction logs and Parquet, Python 3.12 and SQLite. This is a separate correction fixture, not a Kafka-to-Delta pipeline. No hosted Databricks, Spark Structured Streaming, concurrent Delta writers, production retention policy, or warehouse performance was tested. The demo scans metadata versions and the pinned snapshot; at scale, retain a known enablement horizon, prune impacted partitions, bound replay windows, and fence source swaps while a candidate is prepared. A rebuild should be an explicit operator decision after separating expiry from transient access issues.

[Delta Change Data Feed semantics](https://docs.delta.io/delta-change-data-feed/) · [delta-rs 1.7.0 tagged tests](https://github.com/delta-io/delta-rs/blob/python-v1.7.0/python/tests/test_cdf.py) · [Databricks CDF parity reference](https://docs.databricks.com/aws/en/tables/features/change-data-feed)
