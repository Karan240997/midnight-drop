"""Chicago-day restatement, pinned to an explicit committed input prefix."""
import os

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk import CronDataIntervalTimetable
from midnight_store import publish, stage


@dag(
    dag_id="midnight_drop",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="America/Chicago"),
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Chicago"),
    catchup=False,
    max_active_runs=1,
    params={
        "cutoff": Param(0, type="integer", minimum=0, description="0 means no manifest; fail closed"),
        "fail_gate": Param(False, type="boolean"),
    },
    tags=["midnight-drop", "local-lab"],
)
def midnight_drop():
    @task
    def stage_revision():
        context = get_current_context()
        day, cutoff = stage(
            os.environ["MIDNIGHT_DROP_DB"],
            context.get("data_interval_start"),
            context.get("data_interval_end"),
            context["params"]["cutoff"],
        )
        return {"day": day, "cutoff": cutoff}

    @task
    def publish_revision(revision: dict):
        return publish(
            os.environ["MIDNIGHT_DROP_DB"], **revision,
            fail_gate=get_current_context()["params"]["fail_gate"],
        )

    publish_revision(stage_revision())


drop_dag = midnight_drop()
