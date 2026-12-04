"""Runtime settings, read from environment variables (see .env.example).

Two backends are supported so the project runs with or without a GCP account:

* ``STORAGE_BACKEND=gcs``  lands raw files in ``gs://$GCS_BUCKET/raw/...``
  ``STORAGE_BACKEND=local`` lands them under ``$LOCAL_LAKE_DIR/raw/...``
* ``WAREHOUSE_BACKEND=bigquery`` loads into BigQuery datasets ``raw`` / ``staging`` / ``marts``
  ``WAREHOUSE_BACKEND=duckdb``   loads into a local DuckDB file (used by CI and offline dev)
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    storage_backend: str = field(default_factory=lambda: _env("STORAGE_BACKEND", "local"))
    warehouse_backend: str = field(default_factory=lambda: _env("WAREHOUSE_BACKEND", "duckdb"))

    gcp_project: str = field(default_factory=lambda: _env("GCP_PROJECT_ID", ""))
    gcs_bucket: str = field(default_factory=lambda: _env("GCS_BUCKET", "marketpulse"))
    bq_location: str = field(default_factory=lambda: _env("BQ_LOCATION", "asia-south1"))
    raw_dataset: str = field(default_factory=lambda: _env("BQ_RAW_DATASET", "raw"))

    local_lake_dir: Path = field(
        default_factory=lambda: Path(_env("LOCAL_LAKE_DIR", str(PROJECT_ROOT / "data" / "lake")))
    )
    duckdb_path: Path = field(
        default_factory=lambda: Path(_env("DUCKDB_PATH", str(PROJECT_ROOT / "data" / "marketpulse.duckdb")))
    )

    http_timeout: int = field(default_factory=lambda: int(_env("HTTP_TIMEOUT_SECONDS", "30")))
    http_max_retries: int = field(default_factory=lambda: int(_env("HTTP_MAX_RETRIES", "5")))

    def validate(self) -> None:
        if self.storage_backend not in {"gcs", "local"}:
            raise ValueError(f"STORAGE_BACKEND must be 'gcs' or 'local', got {self.storage_backend!r}")
        if self.warehouse_backend not in {"bigquery", "duckdb"}:
            raise ValueError(
                f"WAREHOUSE_BACKEND must be 'bigquery' or 'duckdb', got {self.warehouse_backend!r}"
            )
        if self.warehouse_backend == "bigquery" and not self.gcp_project:
            raise ValueError("GCP_PROJECT_ID is required when WAREHOUSE_BACKEND=bigquery")


def get_settings() -> Settings:
    settings = Settings()
    settings.validate()
    return settings
