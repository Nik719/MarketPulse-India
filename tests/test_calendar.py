import datetime as dt

from extractors.common import calendar


def test_weekend_is_not_trading_day():
    assert not calendar.is_trading_day(dt.date(2024, 12, 7), frozenset())
    assert not calendar.is_trading_day(dt.date(2024, 12, 8), frozenset())


def test_holiday_is_not_trading_day():
    holidays = frozenset({dt.date(2026, 1, 26)})
    assert not calendar.is_trading_day(dt.date(2026, 1, 26), holidays)
    assert calendar.is_trading_day(dt.date(2026, 1, 27), holidays)


def test_trading_days_range():
    days = list(calendar.trading_days(dt.date(2024, 12, 6), dt.date(2024, 12, 10), frozenset()))
    assert days == [dt.date(2024, 12, 6), dt.date(2024, 12, 9), dt.date(2024, 12, 10)]


def test_seed_holidays_load():
    holidays = calendar.load_holidays()
    assert dt.date(2026, 1, 26) in holidays
    assert all(d.weekday() < 5 for d in holidays)


def test_infer_holidays_from_prices(local_env, tmp_path, udiff_zip, monkeypatch):
    import shutil

    from extractors import nse_bhavcopy as nb

    seed = tmp_path / "holidays.csv"
    seed.write_text("holiday_date,description,source\n")
    # load 2 Dec and (a copy relabelled as) 4 Dec; 3 Dec is then a gap
    nb.load_day(dt.date(2024, 12, 2), from_file=udiff_zip)
    monkeypatch.setattr(nb, "validate", lambda df, day: None)
    other = tmp_path / "BhavCopy_NSE_CM_0_0_0_20241204_F_0000.csv.zip"
    shutil.copy(udiff_zip, other)
    nb.load_day(dt.date(2024, 12, 4), from_file=other)

    added = calendar.infer_holidays_from_prices(seed)
    assert added == [dt.date(2024, 12, 3)]
    assert "2024-12-03,No bhavcopy published,inferred_no_bhavcopy" in seed.read_text()
    assert calendar.infer_holidays_from_prices(seed) == []
