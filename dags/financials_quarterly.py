"""Pipeline 2: quarterly company financials.

Runs every evening at 9:00 PM IST, but only does work daily during results
season (from the 10th of Jan/Apr/Jul/Oct to the 15th of the next month, and all
of May for annual results) and on Mondays the rest of the year.

The task processes new XBRL/PDF files in the financials inbox (see
extractors/financial_results.py) and, if anything loaded, updates the
RAW_FINANCIALS asset so dbt_build runs.
"""

from __future__ import annotations

import datetime as dt

import pendulum
from _common import DEFAULT_ARGS, IST, notify_failure, run_date
from airflow.exceptions import AirflowSkipException
from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable
from assets import RAW_FINANCIALS


def in_results_season(day: dt.date) -> bool:
    if day.month in (1, 4, 7, 10):
        return day.day >= 10
    if day.month == 5:
        return True
    if day.month in (2, 8, 11):
        return day.day <= 15
    return False


@dag(
    dag_id="financials_quarterly",
    description="Inbox XBRL/PDF results -> raw.financial_results",
    schedule=CronTriggerTimetable("0 21 * * *", timezone=IST),
    start_date=pendulum.datetime(2026, 12, 1, tz=IST),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": notify_failure},
    tags=["pipeline-2", "documents", "nse"],
)
def financials_quarterly():
    @task.short_circuit(retries=0)
    def should_run(**context) -> bool:
        day = run_date(context)
        run = in_results_season(day) or day.weekday() == 0
        print(f"{day}: results season={in_results_season(day)}, run={run}")
        return run

    @task(outlets=[RAW_FINANCIALS], execution_timeout=dt.timedelta(minutes=30))
    def load_filings() -> dict:
        from extractors.financial_results import run

        summary = run()
        if summary["rejected"]:
            print(f"{len(summary['rejected'])} file(s) rejected: {summary['rejected']}")
        if not summary["loaded"]:
            # Skipping means the RAW_FINANCIALS asset is not updated, so dbt does not rerun.
            raise AirflowSkipException("no new filings in the inbox")
        return {k: v for k, v in summary.items() if k != "rejected"}

    should_run() >> load_filings()


financials_quarterly()
