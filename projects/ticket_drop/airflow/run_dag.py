"""Run the real Airflow DAG in debug mode against a fresh metadata DB per attempt."""
import argparse
from datetime import date
import os

import pendulum

from midnight_drop_airflow import drop_dag
from midnight_store import bounds, init


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("cutoff", type=int)
    parser.add_argument("--fail-gate", action="store_true")
    args = parser.parse_args()
    init(os.environ["MIDNIGHT_DROP_DB"])
    start, end = bounds(args.day)
    # DAG.test uses manual interval inference at logical_date, so pass end midnight
    # to obtain the preceding local calendar day (not a fixed UTC offset).
    run = drop_dag.test(
        logical_date=pendulum.instance(end),
        run_conf={"cutoff": args.cutoff, "fail_gate": args.fail_gate},
    )
    if (run.data_interval_start, run.data_interval_end) != (start, end):
        raise RuntimeError("Airflow inferred a different replay window")
    print(f"RESULT {args.day} cutoff={args.cutoff} state={run.state}", flush=True)
    return 0 if run.state == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
