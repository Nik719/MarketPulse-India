"""Pipeline 1: daily NSE market prices.

Weekdays at 7:00 PM IST: skip holidays, download the CM-UDiFF bhavcopy, land it in
storage, and replace that date in raw.nse_bhavcopy. A successful load updates the
RAW_PRICES asset, which triggers the dbt_build DAG.

Catchup is on, so missed days run automatically. For a bulk backfill either:
  airflow backfill create --dag-id prices_daily --from-date 2023-01-01 --to-date 2023-12-31
or, outside Airflow (faster, one process):
  python -m extractors.nse_bhavcopy backfill --start 2023-01-01 --end 2023-12-31
"""

from __future__ import annotations

import datetime as dt
import os

import pendulum
from _common import DEFAULT_ARGS, IST, notify_failure, run_date
from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable
from assets import RAW_PRICES

START_DATE = pendulum.parse(os.getenv("PRICES_START_DATE", "2023-01-02"), tz=IST)


@dag(
    dag_id="prices_daily",
    description="NSE CM-UDiFF bhavcopy -> GCS -> raw.nse_bhavcopy",
    schedule=CronTriggerTimetable("0 19 * * 1-5", timezone=IST),
    start_date=START_DATE,
    catchup=True,
    max_active_runs=4,
    default_args={**DEFAULT_ARGS, "on_failure_callback": notify_failure},
    tags=["pipeline-1", "batch", "nse"],
)
def prices_daily():
    @task.short_circuit(retries=0)
    def is_trading_day(**context) -> bool:
        from extractors.common.calendar import is_trading_day as check

        day = run_date(context)
        trading = check(day)
        print(f"{day} trading day: {trading}")
        return trading

    @task(
        outlets=[RAW_PRICES],
        # NSE sometimes publishes late: retry for up to ~5 hours with backoff.
        retries=6,
        retry_delay=dt.timedelta(minutes=15),
        retry_exponential_backoff=True,
        max_retry_delay=dt.timedelta(hours=2),
        execution_timeout=dt.timedelta(minutes=20),
    )
    def load_bhavcopy(**context) -> dict:
        from extractors.nse_bhavcopy import load_day

        result = load_day(run_date(context))
        return {
            "trade_date": result.trade_date.isoformat(),
            "rows": result.rows,
            "format": result.source_format,
        }

    is_trading_day() >> load_bhavcopy()


prices_daily()
