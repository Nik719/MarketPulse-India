"""Append one row per pipeline run to ``raw.pipeline_runs`` (monitoring)."""

from __future__ import annotations

import datetime as dt
import logging
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field

import pandas as pd

from extractors.common.config import Settings, get_settings
from extractors.common.warehouse import DUCK_TYPES, duckdb_connect

log = logging.getLogger(__name__)

RUN_SCHEMA = [
    ("run_id", "STRING"),
    ("pipeline", "STRING"),
    ("logical_date", "DATE"),
    ("rows_extracted", "INT64"),
    ("rows_loaded", "INT64"),
    ("rows_rejected", "INT64"),
    ("started_at", "TIMESTAMP"),
    ("finished_at", "TIMESTAMP"),
    ("duration_seconds", "FLOAT64"),
    ("status", "STRING"),
    ("error", "STRING"),
]


@dataclass
class RunStats:
    pipeline: str
    logical_date: dt.date
    rows_extracted: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0
    status: str = "running"
    error: str | None = None
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex)


@contextmanager
def track_run(pipeline: str, logical_date: dt.date, settings: Settings | None = None):
    """Context manager that records duration, row counts and status, even on failure."""
    settings = settings or get_settings()
    stats = RunStats(pipeline=pipeline, logical_date=logical_date)
    started = dt.datetime.now(dt.UTC)
    t0 = time.monotonic()
    try:
        yield stats
        if stats.status == "running":
            stats.status = "success"
    except Exception as exc:
        stats.status = "failed"
        stats.error = f"{type(exc).__name__}: {exc}"[:1000]
        raise
    finally:
        row = {
            "run_id": stats.run_id,
            "pipeline": pipeline,
            "logical_date": logical_date,
            "rows_extracted": stats.rows_extracted,
            "rows_loaded": stats.rows_loaded,
            "rows_rejected": stats.rows_rejected,
            "started_at": started,
            "finished_at": dt.datetime.now(dt.UTC),
            "duration_seconds": round(time.monotonic() - t0, 3),
            "status": stats.status,
            "error": stats.error,
        }
        try:
            _write(row, settings)
        except Exception as exc:  # logging must never mask the real outcome
            log.warning("Could not write pipeline_runs row: %s", exc)


def _write(row: dict, settings: Settings) -> None:
    if settings.warehouse_backend == "bigquery":
        from google.cloud import bigquery

        client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
        table_id = f"{settings.gcp_project}.{settings.raw_dataset}.pipeline_runs"
        job_config = bigquery.LoadJobConfig(
            schema=[bigquery.SchemaField(n, t) for n, t in RUN_SCHEMA],
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        )
        client.load_table_from_dataframe(pd.DataFrame([row]), table_id, job_config=job_config).result()
        return

    con = duckdb_connect(settings)
    try:
        cols = ", ".join(f'"{n}" {DUCK_TYPES[t]}' for n, t in RUN_SCHEMA)
        con.execute(f"create table if not exists {settings.raw_dataset}.pipeline_runs ({cols})")
        placeholders = ", ".join("?" for _ in RUN_SCHEMA)
        con.execute(
            f"insert into {settings.raw_dataset}.pipeline_runs values ({placeholders})",
            [row[n] for n, _ in RUN_SCHEMA],
        )
    finally:
        con.close()
