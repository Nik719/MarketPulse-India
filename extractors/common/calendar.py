"""NSE trading calendar: weekends plus exchange holidays.

Holidays live in ``dbt/seeds/nse_holidays.csv`` so the same list feeds the
Airflow skip logic and ``dim_date`` in dbt. ``refresh_holidays`` pulls the
official list from NSE's holiday API and merges it into that file.
"""

from __future__ import annotations

import csv
import datetime as dt
import logging
from functools import lru_cache
from pathlib import Path

from extractors.common.config import PROJECT_ROOT

log = logging.getLogger(__name__)

HOLIDAY_FILE = PROJECT_ROOT / "dbt" / "seeds" / "nse_holidays.csv"
NSE_HOLIDAY_API = "https://www.nseindia.com/api/holiday-master?type=trading"


@lru_cache(maxsize=4)
def load_holidays(path: Path = HOLIDAY_FILE) -> frozenset[dt.date]:
    if not path.exists():
        log.warning("Holiday file %s not found; only weekends will be skipped", path)
        return frozenset()
    with path.open(newline="", encoding="utf-8") as fh:
        return frozenset(dt.date.fromisoformat(row["holiday_date"]) for row in csv.DictReader(fh))


def is_trading_day(day: dt.date, holidays: frozenset[dt.date] | None = None) -> bool:
    holidays = load_holidays() if holidays is None else holidays
    return day.weekday() < 5 and day not in holidays


def trading_days(start: dt.date, end: dt.date, holidays: frozenset[dt.date] | None = None):
    day = start
    while day <= end:
        if is_trading_day(day, holidays):
            yield day
        day += dt.timedelta(days=1)


def refresh_holidays(path: Path = HOLIDAY_FILE) -> int:  # pragma: no cover - network
    """Merge NSE's published capital-market holidays into the seed file."""
    from extractors.common.http import nse_session

    session = nse_session()
    resp = session.get(NSE_HOLIDAY_API, headers={"Accept": "application/json"}, timeout=30)
    resp.raise_for_status()
    rows = {}
    if path.exists():
        with path.open(newline="", encoding="utf-8") as fh:
            rows = {r["holiday_date"]: r for r in csv.DictReader(fh)}
    for item in resp.json().get("CM", []):
        day = dt.datetime.strptime(item["tradingDate"], "%d-%b-%Y").date().isoformat()
        rows[day] = {"holiday_date": day, "description": item.get("description", ""), "source": "nse_api"}
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["holiday_date", "description", "source"])
        writer.writeheader()
        writer.writerows(sorted(rows.values(), key=lambda r: r["holiday_date"]))
    load_holidays.cache_clear()
    return len(rows)


def infer_holidays_from_prices(path: Path = HOLIDAY_FILE) -> list[dt.date]:
    """Add weekdays with no bhavcopy (inside the loaded range) to the holiday seed.

    NSE publishes a bhavcopy for every trading day, so a weekday between the first
    and last loaded date with no file is a market holiday. Run this after a backfill
    (backfills record such days as ``not_published``). Rows are marked
    ``source = inferred_no_bhavcopy`` so they can be checked against NSE circulars.
    """
    from extractors.common.warehouse import loaded_dates

    loaded = loaded_dates("nse_bhavcopy", "trade_date")
    if not loaded:
        return []
    known = load_holidays(path)
    missing = []
    day, last = min(loaded), max(loaded)
    while day <= last:
        if day.weekday() < 5 and day not in loaded and day not in known:
            missing.append(day)
        day += dt.timedelta(days=1)
    if missing:
        rows = []
        if path.exists():
            with path.open(newline="", encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
        rows += [
            {
                "holiday_date": d.isoformat(),
                "description": "No bhavcopy published",
                "source": "inferred_no_bhavcopy",
            }
            for d in missing
        ]
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=["holiday_date", "description", "source"])
            writer.writeheader()
            writer.writerows(sorted(rows, key=lambda r: r["holiday_date"]))
        load_holidays.cache_clear()
    return missing


if __name__ == "__main__":  # pragma: no cover
    import sys

    logging.basicConfig(level=logging.INFO)
    if len(sys.argv) > 1 and sys.argv[1] == "infer":
        added = infer_holidays_from_prices()
        print(f"added {len(added)} inferred holidays: {[d.isoformat() for d in added]}")
    else:
        print(f"{refresh_holidays()} holidays in {HOLIDAY_FILE}")
