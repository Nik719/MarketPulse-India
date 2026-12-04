"""Load the fixture bhavcopy zips into a DuckDB warehouse, for CI and offline dbt runs.

    python scripts/load_fixtures.py                # uses DUCKDB_PATH (default data/marketpulse.duckdb)
    DUCKDB_PATH=data/ci.duckdb python scripts/load_fixtures.py

Then build dbt against it:
    cd dbt && dbt build --profiles-dir . --target ci --vars "{min_equity_symbols_per_day: 50}"
"""

from __future__ import annotations

import datetime as dt
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("STORAGE_BACKEND", "local")
os.environ.setdefault("WAREHOUSE_BACKEND", "duckdb")

from extractors.financial_results import run as load_financials  # noqa: E402
from extractors.nse_bhavcopy import load_day  # noqa: E402

FIXTURES = ROOT / "tests" / "fixtures" / "bhavcopy"
XBRL_FIXTURES = ROOT / "tests" / "fixtures" / "xbrl"


def date_from_name(name: str) -> dt.date:
    udiff = re.search(r"_(\d{8})_F_", name)
    if udiff:
        return dt.datetime.strptime(udiff.group(1), "%Y%m%d").date()
    legacy = re.search(r"cm(\d{2}[A-Z]{3}\d{4})bhav", name)
    if legacy:
        return dt.datetime.strptime(legacy.group(1), "%d%b%Y").date()
    raise ValueError(f"cannot read a date from {name}")


def main() -> None:
    for path in sorted(FIXTURES.glob("*.zip")):
        result = load_day(date_from_name(path.name), from_file=path)
        print(f"{result.trade_date}: {result.rows} rows ({result.source_format})")
    # Pipeline 2: original filings first, then a restated filing in a later run
    for folder in (XBRL_FIXTURES, XBRL_FIXTURES / "restated"):
        summary = load_financials(folder=folder)
        print(
            f"financials from {folder.name}: {summary['loaded']} loaded, {len(summary['rejected'])} rejected"
        )


if __name__ == "__main__":
    main()
