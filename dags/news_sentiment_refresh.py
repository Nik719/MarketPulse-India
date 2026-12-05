"""Pipeline 4 monitoring and hand-off to dbt (the stream itself is not a DAG).

The Kafka producer and consumer run continuously as their own containers. This DAG runs hourly:

1. ``check_lag``       fails if an article took more than 10 minutes from producer to warehouse
2. ``announce_news``   updates the RAW_NEWS asset when new events arrived since the last run,
                       so ``dbt_build`` rebuilds fct_news_sentiment_daily and mart_news_vs_price
"""

from __future__ import annotations

import datetime as dt

import pendulum
from _common import DEFAULT_ARGS, IST, notify_failure
from airflow.exceptions import AirflowSkipException
from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable
from assets import RAW_NEWS


@dag(
    dag_id="news_sentiment_refresh",
    description="Hourly news-stream health check; triggers dbt when new articles arrived",
    schedule=CronTriggerTimetable("5 * * * *", timezone=IST),
    start_date=pendulum.datetime(2026, 12, 1, tz=IST),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": notify_failure},
    tags=["pipeline-4", "streaming", "news"],
)
def news_sentiment_refresh():
    @task(retries=0)
    def check_lag() -> dict:
        from streaming.health import check_lag as check
        from streaming.settings import get_stream_settings

        stats = check(get_stream_settings().lag_limit_seconds)
        return {k: str(v) for k, v in stats.items()}

    @task(outlets=[RAW_NEWS], execution_timeout=dt.timedelta(minutes=10))
    def announce_news(**context) -> int:
        from streaming.health import news_stats

        since = context["data_interval_start"].subtract(hours=1)
        new = news_stats(since=since)["new_events"]
        if not new:
            raise AirflowSkipException("no new news events in the last interval")
        return int(new)

    check_lag() >> announce_news()


news_sentiment_refresh()
