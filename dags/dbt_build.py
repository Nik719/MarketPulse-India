"""dbt_build: runs after any producer pipeline updates its raw asset.

0. make sure every raw table exists (a pipeline that has not run yet has an empty one)
1. dbt source freshness - warn or fail if a raw table is stale
2. dbt build            - seeds, models, snapshots and tests in dependency order;
                          a failing test stops downstream models and fails the run
"""

from __future__ import annotations

import datetime as dt
import os

import pendulum
from _common import DEFAULT_ARGS, PROJECT_DIR, notify_failure
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from assets import RAW_CORPORATE_ACTIONS, RAW_FINANCIALS, RAW_MACRO, RAW_NEWS, RAW_PRICES

DBT_DIR = os.path.join(PROJECT_DIR, "dbt")
DBT_BIN = os.getenv("DBT_BIN", "dbt")
DBT = f"cd {DBT_DIR} && {DBT_BIN} --no-use-colors"
DBT_FLAGS = "--profiles-dir . --target ${DBT_TARGET:-prod}"


@dag(
    dag_id="dbt_build",
    description="dbt source freshness + dbt build (models, snapshots, tests)",
    # runs when any producer updates its raw table
    schedule=(RAW_PRICES | RAW_FINANCIALS | RAW_CORPORATE_ACTIONS | RAW_NEWS | RAW_MACRO),
    start_date=pendulum.datetime(2023, 1, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 1, "on_failure_callback": notify_failure},
    tags=["dbt", "transform"],
)
def dbt_build():
    ensure_raw = BashOperator(
        task_id="ensure_raw_tables",
        bash_command=f"cd {PROJECT_DIR} && python -m extractors.raw_tables",
    )
    freshness = BashOperator(
        task_id="source_freshness",
        bash_command=f"{DBT} source freshness {DBT_FLAGS}",
    )
    build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build {DBT_FLAGS}",
        execution_timeout=dt.timedelta(minutes=45),
    )
    ensure_raw >> freshness >> build


dbt_build()
