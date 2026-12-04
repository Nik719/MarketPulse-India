"""Pipeline 1: NSE daily market prices (CM-UDiFF Common Bhavcopy).

Steps for one trading date:
  1. download the bhavcopy zip (or read a local zip with --from-file)
  2. land the raw zip and extracted CSV under raw/prices/date=YYYY-MM-DD/
  3. validate the file (right date, expected columns, not empty)
  4. replace that date's rows in raw.nse_bhavcopy (idempotent)
  5. log the run to raw.pipeline_runs

The UDiFF format is the only one NSE publishes from 8 July 2024. For earlier
dates (the backfill starts in January 2023) the extractor falls back to the
legacy ``cmDDMONYYYYbhav.csv.zip`` file and maps its columns onto UDiFF names,
so the raw table has one schema. ``_source_format`` records which file was used.

CLI:
  python -m extractors.nse_bhavcopy run --date 2024-12-02
  python -m extractors.nse_bhavcopy run --date 2024-12-02 --from-file path/to/zip
  python -m extractors.nse_bhavcopy backfill --start 2023-01-01 --end 2024-12-31 [--force]
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import logging
import sys
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from extractors.common import calendar
from extractors.common.config import Settings, get_settings
from extractors.common.http import SourceNotPublished, download_bytes, nse_session
from extractors.common.run_log import track_run
from extractors.common.storage import land_raw_file
from extractors.common.warehouse import loaded_dates, replace_partition

log = logging.getLogger(__name__)

PIPELINE = "prices_daily"
RAW_TABLE = "nse_bhavcopy"
SOURCE = "prices"
UDIFF_CUTOVER = dt.date(2024, 7, 8)  # legacy bhavcopy discontinued from this date

UDIFF_URL = "https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"
LEGACY_URL = (
    "https://nsearchives.nseindia.com/content/historical/EQUITIES/"
    "{d:%Y}/{mon}/cm{d:%d}{mon}{d:%Y}bhav.csv.zip"
)

# Columns of the CM-UDiFF Common Bhavcopy, in file order.
UDIFF_COLUMNS = [
    "TradDt",
    "BizDt",
    "Sgmt",
    "Src",
    "FinInstrmTp",
    "FinInstrmId",
    "ISIN",
    "TckrSymb",
    "SctySrs",
    "XpryDt",
    "FininstrmActlXpryDt",
    "StrkPric",
    "OptnTp",
    "FinInstrmNm",
    "OpnPric",
    "HghPric",
    "LwPric",
    "ClsPric",
    "LastPric",
    "PrvsClsgPric",
    "UndrlygPric",
    "SttlmPric",
    "OpnIntrst",
    "ChngInOpnIntrst",
    "TtlTradgVol",
    "TtlTrfVal",
    "TtlNbOfTxsExctd",
    "SsnId",
    "NewBrdLotQty",
    "Rmks",
    "Rsvd1",
    "Rsvd2",
    "Rsvd3",
    "Rsvd4",
]
REQUIRED_COLUMNS = {
    "TradDt",
    "TckrSymb",
    "SctySrs",
    "OpnPric",
    "HghPric",
    "LwPric",
    "ClsPric",
    "TtlTradgVol",
    "TtlTrfVal",
}

# Legacy bhavcopy column -> UDiFF column
LEGACY_TO_UDIFF = {
    "SYMBOL": "TckrSymb",
    "SERIES": "SctySrs",
    "OPEN": "OpnPric",
    "HIGH": "HghPric",
    "LOW": "LwPric",
    "CLOSE": "ClsPric",
    "LAST": "LastPric",
    "PREVCLOSE": "PrvsClsgPric",
    "TOTTRDQTY": "TtlTradgVol",
    "TOTTRDVAL": "TtlTrfVal",
    "TOTALTRADES": "TtlNbOfTxsExctd",
    "ISIN": "ISIN",
    "TIMESTAMP": "TradDt",
}

RAW_SCHEMA: list[tuple[str, str]] = [(c, "STRING") for c in UDIFF_COLUMNS] + [
    ("trade_date", "DATE"),
    ("_source_format", "STRING"),
    ("_source_file", "STRING"),
    ("_loaded_at", "TIMESTAMP"),
]


class BadSourceFile(ValueError):
    """The downloaded file failed pre-load validation and was not loaded."""


@dataclass
class LoadResult:
    trade_date: dt.date
    status: str  # loaded | skipped_holiday | skipped_existing | not_published
    rows: int = 0
    source_format: str | None = None
    raw_uri: str | None = None


# ---------------------------------------------------------------- parsing
def udiff_url(day: dt.date) -> str:
    return UDIFF_URL.format(d=day)


def legacy_url(day: dt.date) -> str:
    return LEGACY_URL.format(d=day, mon=day.strftime("%b").upper())


def unzip_single_csv(payload: bytes) -> tuple[str, bytes]:
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if len(names) != 1:
            raise BadSourceFile(f"expected one CSV in zip, found {names}")
        return names[0], zf.read(names[0])


def parse_bhavcopy(csv_bytes: bytes, source_format: str) -> pd.DataFrame:
    """Parse either format into a frame with UDiFF columns (all strings)."""
    df = pd.read_csv(io.BytesIO(csv_bytes), dtype=str, keep_default_na=False)
    df.columns = [c.strip() for c in df.columns]
    df = df.loc[:, [c for c in df.columns if c and not c.startswith("Unnamed")]]

    if source_format == "legacy":
        df = df.rename(columns=LEGACY_TO_UDIFF)
        df["TradDt"] = pd.to_datetime(df["TradDt"], format="%d-%b-%Y").dt.strftime("%Y-%m-%d")
        df["BizDt"] = df["TradDt"]
        df["Sgmt"] = "CM"
        df["Src"] = "NSE"
        df["FinInstrmTp"] = "STK"

    for col in UDIFF_COLUMNS:
        if col not in df.columns:
            df[col] = None
    df = df[UDIFF_COLUMNS]
    df = df.apply(lambda s: s.str.strip() if s.dtype == object else s)
    return df.replace({"": None})


def validate(df: pd.DataFrame, day: dt.date) -> None:
    """Pre-load checks, so a bad file never reaches the warehouse."""
    missing = REQUIRED_COLUMNS - set(df.columns[df.notna().any()])
    if missing:
        raise BadSourceFile(f"required columns empty or missing: {sorted(missing)}")
    if df.empty:
        raise BadSourceFile("file has no rows")
    dates = set(pd.to_datetime(df["TradDt"]).dt.date)
    if dates != {day}:
        raise BadSourceFile(f"file trade dates {sorted(dates)} do not match requested {day}")


# ---------------------------------------------------------------- fetching
def fetch(day: dt.date, session=None) -> tuple[bytes, str, str]:
    """Return (zip bytes, source_format, file name). Tries UDiFF, then legacy before cutover."""
    session = session or nse_session()
    url = udiff_url(day)
    try:
        return download_bytes(session, url), "udiff", url.rsplit("/", 1)[-1]
    except SourceNotPublished:
        if day >= UDIFF_CUTOVER:
            raise
        log.info("UDiFF file not found for %s, trying the legacy bhavcopy", day)
    url = legacy_url(day)
    return download_bytes(session, url), "legacy", url.rsplit("/", 1)[-1]


def detect_format(file_name: str) -> str:
    return "udiff" if file_name.lower().startswith("bhavcopy_nse_cm") else "legacy"


# ---------------------------------------------------------------- pipeline
def load_day(
    day: dt.date,
    from_file: Path | None = None,
    settings: Settings | None = None,
    session=None,
) -> LoadResult:
    """Extract, land, validate and load one trading date. Safe to rerun."""
    settings = settings or get_settings()
    with track_run(PIPELINE, day, settings) as stats:
        if from_file is not None:
            payload, file_name = from_file.read_bytes(), from_file.name
            source_format = detect_format(file_name)
        else:
            payload, source_format, file_name = fetch(day, session)

        raw_uri = land_raw_file(SOURCE, day, file_name, payload, settings)
        csv_name, csv_bytes = unzip_single_csv(payload)
        land_raw_file(SOURCE, day, csv_name, csv_bytes, settings)

        df = parse_bhavcopy(csv_bytes, source_format)
        stats.rows_extracted = len(df)
        validate(df, day)

        df["trade_date"] = day
        df["_source_format"] = source_format
        df["_source_file"] = raw_uri
        df["_loaded_at"] = dt.datetime.now(dt.UTC)

        rows = replace_partition(
            RAW_TABLE,
            df,
            RAW_SCHEMA,
            "trade_date",
            day,
            cluster_fields=["TckrSymb"],
            settings=settings,
        )
        stats.rows_loaded = rows
        log.info("%s: loaded %s rows (%s format)", day, rows, source_format)
        return LoadResult(day, "loaded", rows, source_format, raw_uri)


def backfill(
    start: dt.date,
    end: dt.date,
    force: bool = False,
    pause_seconds: float = 1.0,
    settings: Settings | None = None,
) -> list[LoadResult]:
    """Load every trading day in [start, end]. Already-loaded dates are skipped unless force.

    A 404 for a date that the holiday file thinks is a trading day is treated as
    an unlisted holiday and skipped, because historical holiday lists are incomplete.
    """
    settings = settings or get_settings()
    done = set() if force else loaded_dates(RAW_TABLE, "trade_date", settings)
    session = nse_session()
    results: list[LoadResult] = []
    for day in calendar.trading_days(start, end):
        if day in done:
            results.append(LoadResult(day, "skipped_existing"))
            continue
        try:
            results.append(load_day(day, settings=settings, session=session))
        except SourceNotPublished:
            log.warning("%s: no bhavcopy published, treating as a holiday", day)
            results.append(LoadResult(day, "not_published"))
        time.sleep(pause_seconds)  # poll NSE politely
    loaded = sum(r.status == "loaded" for r in results)
    log.info("Backfill %s..%s finished: %s loaded, %s results", start, end, loaded, len(results))
    return results


# ---------------------------------------------------------------- CLI
def _date(value: str) -> dt.date:
    return dt.date.fromisoformat(value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="load one trading date")
    run.add_argument("--date", type=_date, required=True)
    run.add_argument("--from-file", type=Path, help="load a local bhavcopy zip instead of downloading")
    run.add_argument("--ignore-calendar", action="store_true", help="load even if it is a holiday")

    bf = sub.add_parser("backfill", help="load a date range")
    bf.add_argument("--start", type=_date, required=True)
    bf.add_argument("--end", type=_date, default=dt.date.today())
    bf.add_argument("--force", action="store_true", help="reload dates that are already loaded")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.command == "run":
        if not args.ignore_calendar and not calendar.is_trading_day(args.date):
            log.info("%s is not a trading day; nothing to do", args.date)
            return 0
        result = load_day(args.date, from_file=args.from_file)
        print(result)
        return 0

    results = backfill(args.start, args.end, force=args.force)
    for status in ("loaded", "skipped_existing", "not_published"):
        print(f"{status}: {sum(r.status == status for r in results)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
