"""Helpers shared by the MarketPulse DAGs (Airflow 3.x)."""

from __future__ import annotations

import datetime as dt
import logging
import os
import sys

import pendulum

PROJECT_DIR = os.getenv("MARKETPULSE_PROJECT_DIR", "/opt/airflow/project")
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

IST = pendulum.timezone("Asia/Kolkata")
log = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "marketpulse",
    "retries": 3,
    "retry_delay": dt.timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": dt.timedelta(hours=1),
}


def run_date(context) -> dt.date:
    """The business date a run is for, in IST (falls back to run_after for manual runs)."""
    stamp = context.get("logical_date") or context["dag_run"].run_after
    return pendulum.instance(stamp).in_timezone(IST).date()


def notify_failure(context) -> None:
    """Failure callback. Logs for now; Telegram/email alerts are added with monitoring (day 9)."""
    ti = context.get("task_instance")
    log.error(
        "MarketPulse task failed: dag=%s task=%s run=%s",
        ti.dag_id if ti else "?",
        ti.task_id if ti else "?",
        context.get("run_id"),
    )
