"""Monitoring helpers for the news stream (used by the ``news_sentiment_refresh`` DAG).

* ``news_stats``  rows, newest event and worst ingest lag in ``raw.news_events``
* ``check_lag``   raises when the stream has been slower than the limit (default 10 minutes)
"""

from __future__ import annotations

import datetime as dt

from extractors.common.config import Settings, get_settings


def _query(sql: str, settings: Settings):
    if settings.warehouse_backend == "bigquery":
        from google.cloud import bigquery

        client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
        return [tuple(r.values()) for r in client.query(sql).result()]
    from extractors.common.warehouse import duckdb_connect

    con = duckdb_connect(settings)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def news_stats(since: dt.datetime | None = None, settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    fq = f"{settings.raw_dataset}.news_events"
    if settings.warehouse_backend == "bigquery":
        fq = f"`{settings.gcp_project}.{settings.raw_dataset}.news_events`"
        lag = "max(timestamp_diff(consumed_at, produced_at, second))"
        recent = f"countif(_loaded_at > timestamp('{since.isoformat()}'))" if since else "count(*)"
    else:
        lag = "max(date_diff('second', produced_at, consumed_at))"
        recent = (
            f"count(*) filter (where _loaded_at > timestamp '{since.replace(tzinfo=None).isoformat()}')"
            if since
            else "count(*)"
        )
    try:
        rows = _query(f"select count(*), max(published_at), {lag}, {recent} from {fq}", settings)
    except Exception:
        return {"events": 0, "newest": None, "max_lag_seconds": None, "new_events": 0}
    total, newest, max_lag, new = rows[0]
    return {"events": total, "newest": newest, "max_lag_seconds": max_lag, "new_events": new}


def check_lag(limit_seconds: int = 600, settings: Settings | None = None) -> dict:
    stats = news_stats(settings=settings)
    lag = stats["max_lag_seconds"]
    if lag is not None and lag > limit_seconds:
        raise RuntimeError(f"news consumer lag reached {lag}s (limit {limit_seconds}s)")
    return stats
