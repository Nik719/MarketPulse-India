import datetime as dt
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures" / "bhavcopy"


@pytest.fixture
def local_env(tmp_path, monkeypatch):
    """Point both backends at a temporary folder so tests never touch real data or GCP."""
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("WAREHOUSE_BACKEND", "duckdb")
    monkeypatch.setenv("LOCAL_LAKE_DIR", str(tmp_path / "lake"))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "test.duckdb"))
    return tmp_path


@pytest.fixture
def udiff_zip() -> Path:
    return FIXTURES / "BhavCopy_NSE_CM_0_0_0_20241202_F_0000.csv.zip"


@pytest.fixture
def legacy_zip() -> Path:
    return FIXTURES / "cm02JAN2023bhav.csv.zip"


UDIFF_DAY = dt.date(2024, 12, 2)
LEGACY_DAY = dt.date(2023, 1, 2)
