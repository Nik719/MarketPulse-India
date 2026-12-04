"""Pipeline 3: corporate actions.

Runs every evening at 8:00 PM IST. Reads the NSE corporate-actions and symbol-change CSVs
saved in the corporate-actions inbox (see extractors/corporate_actions.py), loads typed
actions into raw.corporate_actions, and updates the RAW_CORPORATE_ACTIONS asset so
dbt_build rebuilds the SCD2 company dimension and the adjusted prices.
"""

from __future__ import annotations

import datetime as dt

import pendulum
from _common import DEFAULT_ARGS, IST, notify_failure
from airflow.exceptions import AirflowSkipException
from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable
from assets import RAW_CORPORATE_ACTIONS


@dag(
    dag_id="corporate_actions",
    description="Inbox NSE corporate-action CSVs -> raw.corporate_actions",
    schedule=CronTriggerTimetable("0 20 * * *", timezone=IST),
    start_date=pendulum.datetime(2026, 12, 1, tz=IST),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": notify_failure},
    tags=["pipeline-3", "reference-data", "nse"],
)
def corporate_actions():
    @task(outlets=[RAW_CORPORATE_ACTIONS], execution_timeout=dt.timedelta(minutes=20))
    def load_actions() -> dict:
        from extractors.corporate_actions import run

        summary = run()
        if summary["rejected"]:
            print(f"{len(summary['rejected'])} row(s)/file(s) rejected: {summary['rejected'][:20]}")
        if not summary["loaded"]:
            raise AirflowSkipException("no corporate actions in the inbox")
        return {k: v for k, v in summary.items() if k != "rejected"}

    load_actions()


corporate_actions()
