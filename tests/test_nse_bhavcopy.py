import datetime as dt
import io
import zipfile

import duckdb
import pandas as pd
import pytest

from extractors import nse_bhavcopy as nb
from extractors.common.http import SourceNotPublished
from tests.conftest import LEGACY_DAY, UDIFF_DAY


def _csv(zip_path):
    return nb.unzip_single_csv(zip_path.read_bytes())[1]


# ------------------------------------------------------------------ URLs
def test_udiff_url():
    assert nb.udiff_url(dt.date(2024, 7, 8)).endswith(
        "/content/cm/BhavCopy_NSE_CM_0_0_0_20240708_F_0000.csv.zip"
    )


def test_legacy_url_uses_upper_month():
    assert nb.legacy_url(dt.date(2023, 1, 2)).endswith("/EQUITIES/2023/JAN/cm02JAN2023bhav.csv.zip")


def test_detect_format():
    assert nb.detect_format("BhavCopy_NSE_CM_0_0_0_20241202_F_0000.csv.zip") == "udiff"
    assert nb.detect_format("cm02JAN2023bhav.csv.zip") == "legacy"


# ------------------------------------------------------------------ parsing
def test_parse_udiff(udiff_zip):
    df = nb.parse_bhavcopy(_csv(udiff_zip), "udiff")
    assert list(df.columns) == nb.UDIFF_COLUMNS
    assert len(df) > 50
    assert set(df["TradDt"]) == {"2024-12-02"}
    nb.validate(df, UDIFF_DAY)


def test_parse_legacy_maps_to_udiff_columns(legacy_zip):
    df = nb.parse_bhavcopy(_csv(legacy_zip), "legacy")
    assert list(df.columns) == nb.UDIFF_COLUMNS
    assert set(df["TradDt"]) == {"2023-01-02"}
    assert set(df["FinInstrmTp"]) == {"STK"}
    assert df.loc[df["TckrSymb"] == "RELIANCE", "ClsPric"].notna().all()
    nb.validate(df, LEGACY_DAY)


def test_validate_rejects_wrong_date(udiff_zip):
    df = nb.parse_bhavcopy(_csv(udiff_zip), "udiff")
    with pytest.raises(nb.BadSourceFile, match="do not match"):
        nb.validate(df, dt.date(2024, 12, 3))


def test_validate_rejects_missing_columns(udiff_zip):
    df = nb.parse_bhavcopy(_csv(udiff_zip), "udiff")
    df["ClsPric"] = None
    with pytest.raises(nb.BadSourceFile, match="ClsPric"):
        nb.validate(df, UDIFF_DAY)


def test_zip_must_hold_one_csv():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("a.csv", "x")
        zf.writestr("b.csv", "y")
    with pytest.raises(nb.BadSourceFile):
        nb.unzip_single_csv(buf.getvalue())


# ------------------------------------------------------------------ fetching
class FakeSession:
    def __init__(self, responses):
        self.responses = responses  # url suffix -> bytes or None (404)
        self.calls = []

    def get(self, url, timeout=None):
        self.calls.append(url)
        body = next((v for k, v in self.responses.items() if url.endswith(k)), None)

        class Resp:
            status_code = 404 if body is None else 200
            content = body or b""

            def raise_for_status(self):
                pass

        return Resp()


def test_fetch_falls_back_to_legacy_before_cutover(local_env, legacy_zip):
    session = FakeSession({"cm02JAN2023bhav.csv.zip": legacy_zip.read_bytes()})
    payload, fmt, name = nb.fetch(LEGACY_DAY, session)
    assert fmt == "legacy" and name == "cm02JAN2023bhav.csv.zip" and payload
    assert len(session.calls) == 2


def test_fetch_after_cutover_does_not_try_legacy(local_env):
    session = FakeSession({})
    with pytest.raises(SourceNotPublished):
        nb.fetch(dt.date(2024, 12, 2), session)
    assert len(session.calls) == 1


# ------------------------------------------------------------------ loading
def _raw_counts(db_path):
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        return con.execute(
            "select trade_date, count(*) from raw.nse_bhavcopy group by 1 order by 1"
        ).fetchall()
    finally:
        con.close()


def test_load_day_is_idempotent(local_env, udiff_zip):
    first = nb.load_day(UDIFF_DAY, from_file=udiff_zip)
    second = nb.load_day(UDIFF_DAY, from_file=udiff_zip)
    assert first.rows == second.rows > 0
    assert _raw_counts(local_env / "test.duckdb") == [(UDIFF_DAY, first.rows)]


def test_load_day_lands_raw_files(local_env, udiff_zip):
    nb.load_day(UDIFF_DAY, from_file=udiff_zip)
    folder = local_env / "lake" / "raw" / "prices" / "date=2024-12-02"
    names = sorted(p.name for p in folder.iterdir())
    assert names == [
        "BhavCopy_NSE_CM_0_0_0_20241202_F_0000.csv",
        "BhavCopy_NSE_CM_0_0_0_20241202_F_0000.csv.zip",
    ]


def test_load_day_logs_runs(local_env, udiff_zip):
    nb.load_day(UDIFF_DAY, from_file=udiff_zip)
    con = duckdb.connect(str(local_env / "test.duckdb"), read_only=True)
    runs = con.execute("select pipeline, status, rows_loaded from raw.pipeline_runs").fetchall()
    con.close()
    assert runs == [("prices_daily", "success", 82)]


def test_failed_load_is_logged_and_nothing_loaded(local_env, udiff_zip):
    with pytest.raises(nb.BadSourceFile):
        nb.load_day(dt.date(2024, 12, 3), from_file=udiff_zip)  # wrong date for the file
    con = duckdb.connect(str(local_env / "test.duckdb"), read_only=True)
    status = con.execute("select status from raw.pipeline_runs").fetchall()
    has_table = con.execute(
        "select count(*) from information_schema.tables where table_name = 'nse_bhavcopy'"
    ).fetchone()[0]
    con.close()
    assert status == [("failed",)]
    assert has_table == 0


def test_backfill_skips_loaded_dates_and_unpublished_days(local_env, udiff_zip, monkeypatch):
    nb.load_day(UDIFF_DAY, from_file=udiff_zip)
    loaded = []

    def fake_load_day(day, settings=None, session=None):
        if day == dt.date(2024, 12, 4):
            raise SourceNotPublished("404")
        loaded.append(day)
        return nb.LoadResult(day, "loaded", 1)

    monkeypatch.setattr(nb, "load_day", fake_load_day)
    monkeypatch.setattr(nb, "nse_session", lambda: None)
    results = nb.backfill(dt.date(2024, 11, 30), dt.date(2024, 12, 4), pause_seconds=0)
    by_status = {r.trade_date: r.status for r in results}
    assert by_status == {
        dt.date(2024, 12, 2): "skipped_existing",
        dt.date(2024, 12, 3): "loaded",
        dt.date(2024, 12, 4): "not_published",
    }
    assert loaded == [dt.date(2024, 12, 3)]


def test_raw_schema_columns_are_unique():
    names = [n for n, _ in nb.RAW_SCHEMA]
    assert len(names) == len(set(names))
    assert isinstance(pd.DataFrame(columns=names), pd.DataFrame)
