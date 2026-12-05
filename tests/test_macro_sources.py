import datetime as dt
import shutil
from pathlib import Path

import duckdb
import pytest

from extractors import macro_sources as ms
from extractors.common import http

FIXTURES = Path(__file__).parent / "fixtures" / "macro"
CATALOG = ms.load_catalog()


def item(name, text, series=None):
    return ms.InboxItem(name, text.encode(), series_hint=series or ms.series_from_name(name, CATALOG))


# ------------------------------------------------------------------ periods and numbers
def test_series_from_name_uses_longest_prefix():
    assert ms.series_from_name("CPI_YOY_COMBINED_2024.csv", CATALOG) == "CPI_YOY_COMBINED"
    assert ms.series_from_name("cpi_index_combined.xlsx", CATALOG) == "CPI_INDEX_COMBINED"
    assert ms.series_from_name("something_else.csv", CATALOG) is None


@pytest.mark.parametrize(
    "text, frequency, expected",
    [
        ("Jun-2024", "M", dt.date(2024, 6, 1)),
        ("2024-06-15", "M", dt.date(2024, 6, 1)),
        ("06/2024", "M", dt.date(2024, 6, 1)),
        ("2024-05-04", "EVENT", dt.date(2024, 5, 4)),
        ("04-05-2022", "EVENT", dt.date(2022, 5, 4)),
        ("Q1 FY2024-25", "Q", dt.date(2024, 4, 1)),
        ("Q2 FY2025-26", "Q", dt.date(2025, 7, 1)),
        ("Q3 FY2024-25", "Q", dt.date(2024, 10, 1)),
        ("Q4 FY2024-25", "Q", dt.date(2025, 1, 1)),
        ("garbage", "M", None),
        (None, "D", None),
    ],
)
def test_parse_period(text, frequency, expected):
    assert ms.parse_period(text, frequency) == expected


@pytest.mark.parametrize(
    "text, expected",
    [("5.08", 5.08), ("1,234.5", 1234.5), (" 6.50 ", 6.5), ("-", None), ("n.a.", None), (None, None)],
)
def test_parse_number(text, expected):
    assert ms.parse_number(text) == expected


# ------------------------------------------------------------------ standardise
def test_monthly_cpi_with_base_year_column():
    rows, warnings = ms.standardise(
        item("CPI_YOY_COMBINED.csv", "month,value,base_year\nJun-2024,5.08,2012\nJul-2024,3.54,2012\n"),
        CATALOG,
    )
    assert [(r["obs_date"], r["value"], r["base_year"]) for r in rows] == [
        (dt.date(2024, 6, 1), 5.08, 2012),
        (dt.date(2024, 7, 1), 3.54, 2012),
    ]
    assert not warnings


def test_gdp_quarter_labels():
    rows, _ = ms.standardise(
        item("GDP_GROWTH_YOY.csv", "quarter,value,base_year\nQ1 FY2024-25,6.7,2011\nQ4 FY2024-25,7.4,2011\n"),
        CATALOG,
    )
    assert [r["obs_date"] for r in rows] == [dt.date(2024, 4, 1), dt.date(2025, 1, 1)]
    assert {r["frequency"] for r in rows} == {"Q"}


def test_missing_base_year_is_rejected_for_indices():
    with pytest.raises(ms.MacroFileError, match="base_year"):
        ms.standardise(item("IIP_YOY.csv", "month,value\nAug-2024,-0.1\n"), CATALOG)


def test_title_rows_above_the_header_are_skipped():
    text = "Reserve Bank of India\nPolicy repo rate\n\nDate,Rate\n2025-02-07,6.25\n2025-04-09,6.00\n"
    rows, _ = ms.standardise(item("REPO_RATE.csv", text), CATALOG)
    assert [r["value"] for r in rows] == [6.25, 6.0]


def test_rows_without_a_value_are_skipped_with_a_warning():
    rows, warnings = ms.standardise(
        item("IIP_YOY.csv", "month,value,base_year\nAug-2024,-,2011\nSep-2024,3.1,2011\n"), CATALOG
    )
    assert len(rows) == 1 and "skipped" in warnings[0]


def test_duplicate_dates_keep_the_last_row():
    rows, _ = ms.standardise(
        item("IIP_YOY.csv", "month,value,base_year\nAug-2024,1.0,2011\nAug-2024,2.0,2011\n"), CATALOG
    )
    assert [r["value"] for r in rows] == [2.0]


def test_unknown_series_is_rejected():
    with pytest.raises(ms.MacroFileError, match="unknown series"):
        ms.standardise(item("mystery.csv", "month,value\nAug-2024,1\n", series=None), CATALOG)


def test_missing_columns_are_rejected():
    with pytest.raises(ms.MacroFileError):
        ms.standardise(item("IIP_YOY.csv", "foo,bar\n1,2\n"), CATALOG)


# ------------------------------------------------------------------ freshness
def test_stale_series_flags_old_monthly_data_but_never_event_series():
    latest = {
        "CPI_YOY_COMBINED": (dt.date(2024, 6, 1), "M"),  # period ends 30 Jun; limit 75 days
        "IIP_YOY": (dt.date(2024, 11, 1), "M"),
        "REPO_RATE": (dt.date(2022, 5, 4), "EVENT"),
    }
    stale = ms.stale_series(latest, today=dt.date(2024, 12, 15))
    assert [s["series_id"] for s in stale] == ["CPI_YOY_COMBINED"]
    assert stale[0]["age_days"] == 168


# ------------------------------------------------------------------ http behaviour
def test_session_retries_on_server_errors_with_backoff():
    session = http.polite_session("TestAgent/1.0")
    adapter = session.get_adapter("https://example.org")
    retry = adapter.max_retries
    assert retry.total >= 3 and retry.backoff_factor > 0
    assert 503 in retry.status_forcelist and 429 in retry.status_forcelist
    assert session.headers["User-Agent"] == "TestAgent/1.0"


def test_a_failing_download_does_not_stop_the_other_links(tmp_path, monkeypatch):
    (tmp_path / "urls.txt").write_text(
        "# comment\nIIP_YOY https://bad.example/iip.csv\nREPO_RATE https://ok.example/repo.csv\n"
    )

    def fake_download(session, url):
        if "bad" in url:
            raise OSError("connection reset")
        return b"date,value\n2025-02-07,6.25\n"

    monkeypatch.setattr(ms, "download_bytes", fake_download)
    monkeypatch.setattr(ms, "polite_session", lambda: object())
    items = ms.read_inbox(tmp_path, CATALOG)
    assert [i.series_hint for i in items] == ["REPO_RATE"]
    assert items[0].url == "https://ok.example/repo.csv"


# ------------------------------------------------------------------ load into the warehouse
def _rows(env, sql):
    con = duckdb.connect(str(env / "test.duckdb"), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


@pytest.fixture
def inbox(local_env):
    folder = local_env / "inbox"
    shutil.copytree(FIXTURES, folder, ignore=shutil.ignore_patterns("README.md"))
    return folder


def test_run_loads_all_series_and_is_idempotent(local_env, inbox):
    first = ms.run(folder=inbox)
    second = ms.run(folder=inbox)
    assert first["new_files"] == 5 and not first["rejected"]
    assert second["new_files"] == 0 and second["rows_loaded"] == 0
    assert set(first["series"]) == {
        "REPO_RATE",
        "USDINR_REF",
        "CPI_YOY_COMBINED",
        "IIP_YOY",
        "GDP_GROWTH_YOY",
    }
    assert _rows(local_env, "select count(*) from raw.macro_series") == [(first["rows_loaded"],)]


def test_a_revised_file_adds_a_new_version_instead_of_overwriting(local_env, inbox):
    ms.run(folder=inbox)
    path = inbox / "IIP_YOY.csv"
    lines = path.read_text().splitlines()
    path.write_text("\n".join(lines[:-1] + [lines[-1].rsplit(",", 2)[0] + ",9.9,2011"]) + "\n")
    summary = ms.run(folder=inbox)
    assert summary["new_files"] == 1
    versions = _rows(
        local_env, "select count(distinct file_sha256) from raw.macro_series where series_id = 'IIP_YOY'"
    )
    assert versions == [(2,)]


def test_a_bad_file_is_rejected_and_the_rest_still_load(local_env, inbox):
    (inbox / "REPO_RATE_bad.csv").write_text("foo,bar\n1,2\n")
    summary = ms.run(folder=inbox)
    assert len(summary["rejected"]) == 1 and summary["rejected"][0]["file"] == "REPO_RATE_bad.csv"
    assert summary["rows_loaded"] > 0
