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

from extractors.corporate_actions import run as load_corporate_actions  # noqa: E402
from extractors.financial_results import run as load_financials  # noqa: E402
from extractors.macro_sources import run as load_macro  # noqa: E402
from extractors.nse_bhavcopy import load_day  # noqa: E402
from extractors.raw_tables import ensure_all  # noqa: E402
from streaming import news_producer, sentiment_consumer  # noqa: E402
from streaming.bus import MemoryBus  # noqa: E402
from streaming.settings import StreamSettings  # noqa: E402

FIXTURES = ROOT / "tests" / "fixtures" / "bhavcopy"
XBRL_FIXTURES = ROOT / "tests" / "fixtures" / "xbrl"
ACTION_FIXTURES = ROOT / "tests" / "fixtures" / "corporate_actions"
NEWS_FIXTURES = ROOT / "tests" / "fixtures" / "news"
MACRO_FIXTURES = ROOT / "tests" / "fixtures" / "macro"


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
    # Pipeline 3: fixture NSE corporate-action and symbol-change CSVs
    summary = load_corporate_actions(folder=ACTION_FIXTURES)
    print(
        f"corporate actions: {summary['loaded']} loaded {summary['by_type']}, "
        f"{len(summary['rejected'])} rejected"
    )
    # Pipeline 4: sample RSS files through the producer and consumer logic (in-memory bus, no broker)
    bus = MemoryBus()
    stream = StreamSettings(state_dir=ROOT / "data" / "state_fixture", batch_size=50, batch_seconds=0.01)
    seen = stream.state_dir / "news_seen.json"
    seen.unlink(missing_ok=True)
    for feed in sorted(NEWS_FIXTURES.glob("*.xml")):
        news_producer.publish_file(bus, feed, feed.stem, stream)
    news = sentiment_consumer.run_consumer(bus, stream, once=True)
    print(f"news: {news['loaded']} articles loaded in {news['batches']} batch(es)")
    # Pipeline 5: macro series (repo rate real, the others synthetic; see tests/fixtures/macro/README.md)
    macro = load_macro(folder=MACRO_FIXTURES)
    print(f"macro: {macro['rows_loaded']} rows, series {macro['series']}, {len(macro['rejected'])} rejected")
    ensure_all()


if __name__ == "__main__":
    main()
