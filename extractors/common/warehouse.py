"""Idempotent loads into the raw layer of the warehouse (BigQuery or DuckDB).

``replace_partition`` replaces exactly one date's rows, so rerunning a date
never duplicates data:

* BigQuery: a load job into ``table$YYYYMMDD`` with WRITE_TRUNCATE. The table is
  partitioned by day on ``partition_field`` and clustered by ``cluster_fields``.
* DuckDB: DELETE that date, then INSERT, inside one transaction.

``replace_keys`` does the same for tables keyed by an id instead of a date
(for example one row per filing): rows whose key is in the batch are replaced.
"""

from __future__ import annotations

import datetime as dt
import logging

import pandas as pd

from extractors.common.config import Settings, get_settings

log = logging.getLogger(__name__)

# Logical column types used across both backends.
BQ_TYPES = {
    "STRING": "STRING",
    "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP",
    "INT64": "INT64",
    "FLOAT64": "FLOAT64",
    "BOOL": "BOOL",
}
DUCK_TYPES = {
    "STRING": "VARCHAR",
    "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP",
    "INT64": "BIGINT",
    "FLOAT64": "DOUBLE",
    "BOOL": "BOOLEAN",
}


def _coerce(df: pd.DataFrame, schema: list[tuple[str, str]]) -> pd.DataFrame:
    """Order columns as in ``schema`` and coerce values to their logical types."""
    out = pd.DataFrame(index=df.index)
    for name, kind in schema:
        col = df[name] if name in df.columns else pd.Series([None] * len(df), index=df.index)
        if kind == "STRING":
            out[name] = col.astype("string").where(col.notna(), None).astype(object)
        elif kind == "DATE":
            out[name] = pd.to_datetime(col).dt.date
        elif kind == "TIMESTAMP":
            out[name] = pd.to_datetime(col, utc=True)
        elif kind == "INT64":
            out[name] = pd.to_numeric(col).astype("Int64")
        elif kind == "FLOAT64":
            out[name] = pd.to_numeric(col).astype(float)
        elif kind == "BOOL":
            out[name] = col.astype("boolean")
        else:  # pragma: no cover - programming error
            raise ValueError(f"unknown type {kind}")
    return out


def replace_partition(
    table: str,
    df: pd.DataFrame,
    schema: list[tuple[str, str]],
    partition_field: str,
    day: dt.date,
    cluster_fields: list[str] | None = None,
    settings: Settings | None = None,
) -> int:
    """Replace the rows of ``table`` for ``day`` with ``df``. Returns rows loaded."""
    settings = settings or get_settings()
    frame = _coerce(df, schema)
    if (frame[partition_field] != day).any():
        raise ValueError(f"all rows must have {partition_field} == {day}")

    if settings.warehouse_backend == "bigquery":
        return _replace_bigquery(table, frame, schema, partition_field, day, cluster_fields, settings)
    return _replace_duckdb(table, frame, schema, partition_field, day, settings)


def _replace_bigquery(table, frame, schema, partition_field, day, cluster_fields, settings) -> int:
    from google.cloud import bigquery

    client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
    table_id = f"{settings.gcp_project}.{settings.raw_dataset}.{table}"
    job_config = bigquery.LoadJobConfig(
        schema=[bigquery.SchemaField(n, BQ_TYPES[t]) for n, t in schema],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field=partition_field
        ),
        clustering_fields=cluster_fields,
    )
    destination = f"{table_id}${day:%Y%m%d}"
    job = client.load_table_from_dataframe(frame, destination, job_config=job_config)
    job.result()
    log.info("Loaded %s rows into %s", len(frame), destination)
    return len(frame)


def duckdb_connect(settings: Settings | None = None):
    import duckdb

    settings = settings or get_settings()
    settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.duckdb_path))
    con.execute(f"create schema if not exists {settings.raw_dataset}")
    return con


def _replace_duckdb(table, frame, schema, partition_field, day, settings) -> int:
    con = duckdb_connect(settings)
    fq = f"{settings.raw_dataset}.{table}"
    cols = ", ".join(f'"{n}" {DUCK_TYPES[t]}' for n, t in schema)
    try:
        con.execute(f"create table if not exists {fq} ({cols})")
        con.execute("begin transaction")
        con.execute(f'delete from {fq} where "{partition_field}" = ?', [day])
        con.register("incoming", frame)
        col_list = ", ".join(f'"{n}"' for n, _ in schema)
        con.execute(f"insert into {fq} ({col_list}) select {col_list} from incoming")
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
    finally:
        con.close()
    log.info("Loaded %s rows into duckdb %s for %s", len(frame), fq, day)
    return len(frame)


def loaded_dates(table: str, partition_field: str, settings: Settings | None = None) -> set[dt.date]:
    """Dates already present in a raw table (used by backfills to skip work)."""
    settings = settings or get_settings()
    if settings.warehouse_backend == "bigquery":
        from google.cloud import bigquery

        client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
        sql = (
            f"select distinct {partition_field} as d "
            f"from `{settings.gcp_project}.{settings.raw_dataset}.{table}`"
        )
        try:
            return {row.d for row in client.query(sql).result()}
        except Exception:  # table does not exist yet
            return set()

    con = duckdb_connect(settings)
    try:
        rows = con.execute(
            f'select distinct "{partition_field}" from {settings.raw_dataset}.{table}'
        ).fetchall()
        return {r[0] for r in rows}
    except Exception:
        return set()
    finally:
        con.close()


def replace_keys(
    table: str,
    df: pd.DataFrame,
    schema: list[tuple[str, str]],
    key: str,
    cluster_fields: list[str] | None = None,
    settings: Settings | None = None,
) -> int:
    """Replace rows of ``table`` whose ``key`` appears in ``df``, then insert ``df``."""
    settings = settings or get_settings()
    frame = _coerce(df, schema)
    if frame.empty:
        return 0
    if settings.warehouse_backend == "bigquery":
        return _replace_keys_bigquery(table, frame, schema, key, cluster_fields, settings)

    con = duckdb_connect(settings)
    fq = f"{settings.raw_dataset}.{table}"
    cols = ", ".join(f'"{n}" {DUCK_TYPES[t]}' for n, t in schema)
    col_list = ", ".join(f'"{n}"' for n, _ in schema)
    try:
        con.execute(f"create table if not exists {fq} ({cols})")
        con.register("incoming", frame)
        con.execute("begin transaction")
        con.execute(f'delete from {fq} where "{key}" in (select "{key}" from incoming)')
        con.execute(f"insert into {fq} ({col_list}) select {col_list} from incoming")
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
    finally:
        con.close()
    log.info("Upserted %s rows into duckdb %s", len(frame), fq)
    return len(frame)


def _replace_keys_bigquery(table, frame, schema, key, cluster_fields, settings) -> int:
    import uuid

    from google.cloud import bigquery

    client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
    dataset = f"{settings.gcp_project}.{settings.raw_dataset}"
    bq_schema = [bigquery.SchemaField(n, BQ_TYPES[t]) for n, t in schema]
    target = bigquery.Table(f"{dataset}.{table}", schema=bq_schema)
    target.clustering_fields = cluster_fields
    client.create_table(target, exists_ok=True)

    stage_id = f"{dataset}._stage_{table}_{uuid.uuid4().hex[:8]}"
    job_config = bigquery.LoadJobConfig(
        schema=bq_schema, write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )
    client.load_table_from_dataframe(frame, stage_id, job_config=job_config).result()
    cols = ", ".join(f"`{n}`" for n, _ in schema)
    script = f"""
        begin transaction;
        delete from `{dataset}.{table}` where `{key}` in (select `{key}` from `{stage_id}`);
        insert into `{dataset}.{table}` ({cols}) select {cols} from `{stage_id}`;
        commit transaction;
    """
    try:
        client.query(script).result()
    finally:
        client.delete_table(stage_id, not_found_ok=True)
    log.info("Upserted %s rows into %s.%s", len(frame), dataset, table)
    return len(frame)


def existing_keys(table: str, key: str, settings: Settings | None = None) -> set[str]:
    """Values of ``key`` already in a raw table (empty if the table does not exist)."""
    settings = settings or get_settings()
    if settings.warehouse_backend == "bigquery":
        from google.cloud import bigquery

        client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
        sql = f"select distinct `{key}` as k from `{settings.gcp_project}.{settings.raw_dataset}.{table}`"
        try:
            return {row.k for row in client.query(sql).result()}
        except Exception:
            return set()
    con = duckdb_connect(settings)
    try:
        return {
            r[0]
            for r in con.execute(f'select distinct "{key}" from {settings.raw_dataset}.{table}').fetchall()
        }
    except Exception:
        return set()
    finally:
        con.close()


def ensure_table(
    table: str,
    schema: list[tuple[str, str]],
    cluster_fields: list[str] | None = None,
    settings: Settings | None = None,
) -> None:
    """Create an empty raw table if it does not exist, so dbt can read it before the first load."""
    settings = settings or get_settings()
    if settings.warehouse_backend == "bigquery":
        from google.cloud import bigquery

        client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
        target = bigquery.Table(
            f"{settings.gcp_project}.{settings.raw_dataset}.{table}",
            schema=[bigquery.SchemaField(n, BQ_TYPES[t]) for n, t in schema],
        )
        target.clustering_fields = cluster_fields
        client.create_table(target, exists_ok=True)
        return
    con = duckdb_connect(settings)
    try:
        cols = ", ".join(f'"{n}" {DUCK_TYPES[t]}' for n, t in schema)
        con.execute(f"create table if not exists {settings.raw_dataset}.{table} ({cols})")
    finally:
        con.close()
