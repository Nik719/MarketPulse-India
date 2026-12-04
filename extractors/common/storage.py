"""Raw-file landing zone: Google Cloud Storage or a local folder with the same layout.

Layout: raw/<source>/date=YYYY-MM-DD/<filename>
Writing the same file twice overwrites it, so reruns are idempotent.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

from extractors.common.config import Settings, get_settings


def raw_object_path(source: str, day: dt.date, filename: str) -> str:
    return f"raw/{source}/date={day.isoformat()}/{filename}"


def land_raw_file(
    source: str,
    day: dt.date,
    filename: str,
    payload: bytes,
    settings: Settings | None = None,
) -> str:
    """Store raw bytes and return their URI (gs://... or an absolute local path)."""
    settings = settings or get_settings()
    object_path = raw_object_path(source, day, filename)

    if settings.storage_backend == "gcs":
        from google.cloud import storage  # imported lazily: optional in local mode

        client = storage.Client(project=settings.gcp_project or None)
        blob = client.bucket(settings.gcs_bucket).blob(object_path)
        blob.upload_from_string(payload)
        return f"gs://{settings.gcs_bucket}/{object_path}"

    target = Path(settings.local_lake_dir) / object_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload)
    return str(target.resolve())
