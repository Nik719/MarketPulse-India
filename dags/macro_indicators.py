"""Pipeline 5: macro indicators (repo rate, USD/INR, CPI, IIP, GDP).

Runs every evening at 7:30 PM IST. Loads the files saved in the macro inbox (see
extractors/macro_sources.py) into raw.macro_series, then checks that no series has gone stale.
Updating RAW_MACRO makes dbt_build rebuild the trading-day macro table and the rate-impact study.
"""

from __future__ import annotations

import datetime as dt

import pendulum
from _common import DEFAULT_ARGS, IST, notify_failure
from airflow.exceptions import AirflowSkipException
from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable
from assets import RAW_MACRO


@dag(
    dag_id="macro_indicators",
    description="Inbox macro files -> raw.macro_series, then a freshness check",
    schedule=CronTriggerTimetable("30 19 * * *", timezone=IST),
    start_date=pendulum.datetime(2026, 12, 1, tz=IST),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": notify_failure},
    tags=["pipeline-5", "macro"],
)
def macro_indicators():
    @task(outlets=[RAW_MACRO], execution_timeout=dt.timedelta(minutes=20))
    def load_macro() -> dict:
        from extractors.macro_sources import run

        summary = run()
        if summary["rejected"]:
            print(f"{len(summary['rejected'])} file(s) rejected: {summary['rejected'][:20]}")
        if not summary["new_files"]:
            raise AirflowSkipException("no new macro files in the inbox")
        return {k: v for k, v in summary.items() if k != "rejected"}

    # trigger_rule keeps the check running even when the load was skipped (nothing new)
    @task(trigger_rule="none_failed")
    def freshness() -> dict:
        from extractors.macro_sources import check_freshness

        return check_freshness()

    load_macro() >> freshness()


macro_indicators()
