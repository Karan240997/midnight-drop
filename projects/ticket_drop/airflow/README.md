# Midnight Drop | Don't publish the wrong midnight

**Live demo prompt:** A ticket drop spans the night Chicago sets its clocks back. Two different sales both show “1:30 a.m.” Finance already sees $95 when a $30 refund arrives. What should happen if the late correction builds successfully but fails publication?

The DAG stages one revision for a Chicago business day and a **fixed committed input cutoff**. It then validates and atomically points the serving query at that revision. Staging is not publication.

## Run locally

Python 3.12, a dedicated virtual environment, and no cloud accounts. Install packages before the interview; all execution is local after installation.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
pip install 'apache-airflow==3.4.0' --constraint \
  'https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt'
pip check
PYTHONPATH=dags python -m unittest -v test_publication
bash verify_airflow.sh
```

The shell script uses private temporary directories, initializes the real Airflow metadata DB and invokes `DAG.test()` seven times. It reuses the business store across attempts but uses fresh Airflow metadata for repeat logical dates. The script expects two intentionally failed DAG runs and rejects any other failure.

| Run | Airflow state | Readers see |
|---|---|---|
| Fall-back day, cutoff 4 | Success | $95, 4 unique events |
| Same day, cutoff 7, gate injected | Failed | Still $95; $65 is only staged |
| Same-day retry with cutoff 7 | Success | $65, 5 unique events |
| Repeat the same manifest | Success | Still $65 |
| Stale replay at cutoff 4 | Failed | Still $65 |
| Following Chicago day | Success | $12; exact end boundary goes here |
| Spring-forward day | Success | Valid 23-hour window, $0 in this fixture |

## Walk through the failure

1. **Use the schedule's data interval, not wall-clock execution time.** Explicit `CronDataIntervalTimetable` yields a nonempty window from local midnight to local midnight. Nov 1, 2026 is `[05:00 UTC, 06:00 UTC next day)`, or 25 hours. Both local 1:30 a.m. events are distinct instants; a fixed 24-hour query misses the $5 sale and falsely returns $90. Mar 8, 2026 is 23 hours. The task rejects absent or incorrectly shaped windows.
2. **Pin arrival and effective time independently.** A positive cutoff selects a complete delivery prefix. Event effective time selects the business day within that prefix. Cutoff 7 includes an old-effective $30 refund, a next-day $12 sale and a repeat delivery of a prior sale; the $65 revision contains only the eligible unique events.
3. **Never serve an unapproved revision.** The worker writes an immutable revision keyed by (day, cutoff). Publish advances the day’s pointer inside one SQLite transaction, guarded against stale cutoffs. A single read joins the pointer and revision, so the reader does not see stage-only results. Identical retries converge; source event ID conflicts fail closed.

## Boundaries

This is a **local replay and publication drill**, not a deployed scheduler or a test of Airflow's backfill CLI, browser UI, executor, external worker, dbt, Kafka, Snowflake, parallel runs, or financial settlement. Its DST fixture is separate from the Kafka and dbt fixtures. The DAG defaults to cutoff 0 and intentionally fails without an explicit manifest; a deployed scheduled version would first obtain a committed manifest from an ingestion control table. The staging task scans bounded fixture history, and the database assumes append-only input. At warehouse scale, recompute only affected partitions and publish using a conditional pointer in the same transactional catalog as the immutable result; add reconciliation, privileges, retention and concurrent-writer tests before rollout.

[Airflow timetable semantics](https://airflow.apache.org/docs/apache-airflow/3.4.0/authoring-and-scheduling/timetable.html) · [Airflow DAG debug mode](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/debug.html)
