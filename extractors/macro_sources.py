"""Pipeline 5: macroeconomic indicators (RBI repo rate and USD/INR, MoSPI CPI, IIP, GDP).

RBI DBIE and MoSPI do not offer a keyless, scriptable download, and MoSPI's API needs an account
and a token that lasts 15 minutes. So the series reach the pipeline through an **inbox folder**
(``MACRO_INBOX_DIR``, default ``data/inbox/macro``), exactly like Pipelines 2 and 3. Save each
export as CSV or Excel and name it after the series it holds:

    REPO_RATE.csv   USDINR_REF_2025.xlsx   CPI_YOY_COMBINED.csv   IIP_YOY.csv   GDP_GROWTH_YOY.csv

The series ids, units, frequencies, allowed ranges and release lags live in one place,
``dbt/seeds/macro_series_catalog.csv``. A file needs a date column and a value column (names
below), and may add ``base_year``, ``revision_date``, ``series_id`` and ``unit``. Every row of
every series is standardised to the same long layout: series_id, obs_date, value, unit, frequency,
base_year (+ revision date, source and load time).

Dates: daily and event series use the exact date; monthly series are stored on the first of the
month; quarterly series on the first day of the calendar quarter. Labels such as ``Oct-2025``,
``2025-10`` and ``Q2 FY2025-26`` (Indian financial year, April to March) are understood.

A file is identified by its SHA-256, so it is loaded once and reprocessing replaces its rows. A
revised release is a new file: both versions are kept and dbt uses the latest.

``urls.txt`` in the inbox may list ``SERIES_ID https://...`` lines; each is downloaded with retries
and exponential backoff when the host allows scripts. A failed link is logged and skipped.

CLI:
  python -m extractors.macro_sources run [--force] [--inbox DIR]
  python -m extractors.macro_sources parse FILE      # show what would be loaded
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import logging
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from extractors.common.config import PROJECT_ROOT, Settings, get_settings
from extractors.common.http import download_bytes, polite_session
from extractors.common.run_log import track_run
from extractors.common.storage import land_raw_file
from extractors.common.warehouse import existing_keys, replace_keys

log = logging.getLogger(__name__)

PIPELINE = "macro_indicators"
RAW_TABLE = "macro_series"
SOURCE = "macro"
CATALOG_PATH = PROJECT_ROOT / "dbt" / "seeds" / "macro_series_catalog.csv"

RAW_SCHEMA: list[tuple[str, str]] = [
    ("file_sha256", "STRING"),
    ("series_id", "STRING"),
    ("obs_date", "DATE"),
    ("value", "FLOAT64"),
    ("unit", "STRING"),
    ("frequency", "STRING"),
    ("base_year", "INT64"),
    ("revision_date", "DATE"),
    ("source", "STRING"),
    ("source_file", "STRING"),
    ("source_url", "STRING"),
    ("_loaded_at", "TIMESTAMP"),
]


def _names(text: str) -> set[str]:
    return set(text.split())


COLUMN_ALIASES = {
    "date": _names(
        "DATE OBS_DATE PERIOD MONTH QUARTER AS_ON AS_ON_DATE REFERENCE_DATE EFFECTIVE_DATE YEAR_MONTH"
    ),
    "value": _names("VALUE RATE INDEX LEVEL INFLATION YOY GROWTH REFERENCE_RATE"),
    "series_id": _names("SERIES_ID SERIES"),
    "base_year": _names("BASE_YEAR BASE"),
    "revision_date": _names("REVISION_DATE RELEASE_DATE REVISED_ON"),
    "unit": _names("UNIT UNITS"),
}
NULL_TEXT = {"", "-", "--", "na", "n/a", "nan", "none", "null", "..."}
QUARTER_LABEL = re.compile(r"Q\s*([1-4])\s*(?:FY)?\s*[-:,]?\s*(\d{4})(?:\s*[-/]\s*(\d{2,4}))?", re.I)


class MacroFileError(Exception):
    """The file cannot be turned into series rows (wrong series, no date/value column, ...)."""


@dataclass(frozen=True)
class SeriesInfo:
    series_id: str
    unit: str
    frequency: str  # D | EVENT | M | Q
    source: str
    default_base_year: int | None
    needs_base_year: bool


@dataclass
class InboxItem:
    name: str
    payload: bytes
    url: str | None = None
    series_hint: str | None = None

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.payload).hexdigest()


def inbox_dir() -> Path:
    configured = os.getenv("MACRO_INBOX_DIR")
    return Path(configured) if configured else PROJECT_ROOT / "data" / "inbox" / "macro"


# ------------------------------------------------------------------ catalogue
def load_catalog(path: Path = CATALOG_PATH) -> dict[str, SeriesInfo]:
    df = pd.read_csv(path, dtype=str).fillna("")
    return {
        r.series_id: SeriesInfo(
            r.series_id,
            r.unit,
            r.frequency,
            r.source,
            int(r.default_base_year) if r.default_base_year else None,
            r.needs_base_year.strip().lower() == "true",
        )
        for r in df.itertuples()
    }


def series_from_name(name: str, catalog: dict[str, SeriesInfo]) -> str | None:
    """The longest catalogue id that the file name starts with (``USDINR_REF_2025.csv`` -> USDINR_REF)."""
    stem = Path(name).stem.upper()
    matches = [
        sid for sid in catalog if stem == sid or stem.startswith(sid + "_") or stem.startswith(sid + "-")
    ]
    return max(matches, key=len) if matches else None


# ------------------------------------------------------------------ parsing helpers
def parse_period(value, frequency: str) -> dt.date | None:
    """Turn a date or period label into the stored observation date for ``frequency``."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, (dt.datetime, pd.Timestamp)):
        parsed = pd.Timestamp(value)
    else:
        text = str(value).strip()
        if text.lower() in NULL_TEXT:
            return None
        quarter = QUARTER_LABEL.search(text)
        if quarter:  # Indian FY: Q1 = Apr-Jun, Q2 = Jul-Sep, Q3 = Oct-Dec, Q4 = Jan-Mar
            q, start_year = int(quarter.group(1)), int(quarter.group(2))
            month, year = (
                {1: (4, 0), 2: (7, 0), 3: (10, 0), 4: (1, 1)}[q][0],
                start_year + {1: 0, 2: 0, 3: 0, 4: 1}[q],
            )
            parsed = pd.Timestamp(year=year, month=month, day=1)
        else:
            iso = bool(re.match(r"\d{4}-\d{2}-\d{2}", text))
            parsed = pd.to_datetime(text, dayfirst=not iso, errors="coerce")
            if pd.isna(parsed):
                return None
    if frequency == "M":
        return parsed.replace(day=1).date()
    if frequency == "Q":
        return parsed.replace(month=3 * ((parsed.month - 1) // 3) + 1, day=1).date()
    return parsed.date()


def parse_number(value) -> float | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).replace(",", "").replace("%", "").strip()
    if text.lower() in NULL_TEXT:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _canonical(col) -> str:
    return re.sub(r"[\s\-/().]+", "_", str(col).strip().upper()).strip("_")


def read_table(name: str, payload: bytes) -> pd.DataFrame:
    """CSV or Excel into a table of strings. Leading title rows (common in DBIE exports) are skipped."""
    lower = name.lower()
    if lower.endswith((".xlsx", ".xlsm", ".xls")):
        raw = pd.read_excel(io.BytesIO(payload), header=None, dtype=object)
    else:
        text = payload.decode("utf-8-sig", errors="replace")
        # the csv module (not read_csv): title rows have fewer cells than the data rows below them
        rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
        width = max((len(r) for r in rows), default=0)
        raw = pd.DataFrame([r + [None] * (width - len(r)) for r in rows], dtype=object)
    for i in range(min(len(raw), 30)):
        cells = {_canonical(c) for c in raw.iloc[i].dropna()}
        if cells & COLUMN_ALIASES["date"] and cells & (COLUMN_ALIASES["value"] | {"VALUE"}):
            frame = raw.iloc[i + 1 :].copy()
            frame.columns = [str(c) for c in raw.iloc[i]]
            return frame.reset_index(drop=True)
    # no recognisable header: treat the first two columns as date, value
    frame = raw.dropna(how="all").iloc[:, :2].copy()
    frame.columns = ["date", "value"]
    return frame.reset_index(drop=True)


def _pick(df: pd.DataFrame, kind: str) -> str | None:
    for col in df.columns:
        if _canonical(col) in COLUMN_ALIASES[kind]:
            return col
    return None


def standardise(item: InboxItem, catalog: dict[str, SeriesInfo]) -> tuple[list[dict], list[str]]:
    """File -> (rows in the long layout, warnings). Raises MacroFileError for an unusable file."""
    df = read_table(item.name, item.payload)
    date_col, value_col = _pick(df, "date"), _pick(df, "value")
    if date_col is None or value_col is None:
        raise MacroFileError(f"need a date and a value column; found {list(df.columns)}")
    sid_col, base_col = _pick(df, "series_id"), _pick(df, "base_year")
    rev_col, unit_col = _pick(df, "revision_date"), _pick(df, "unit")

    file_series = item.series_hint or series_from_name(item.name, catalog)
    rows: list[dict] = []
    warnings: list[str] = []
    skipped = 0
    for _, r in df.iterrows():
        sid = str(r[sid_col]).strip().upper() if sid_col and pd.notna(r[sid_col]) else file_series
        if sid not in catalog:
            raise MacroFileError(
                f"unknown series {sid!r}; name the file after a series in macro_series_catalog.csv"
            )
        info = catalog[sid]
        obs_date = parse_period(r[date_col], info.frequency)
        value = parse_number(r[value_col])
        if obs_date is None or value is None:
            skipped += 1
            continue
        base = parse_number(r[base_col]) if base_col else None
        base_year = int(base) if base is not None else info.default_base_year
        if info.needs_base_year and base_year is None:
            raise MacroFileError(f"{sid} needs a base_year (column or catalogue default)")
        rows.append(
            {
                "series_id": sid,
                "obs_date": obs_date,
                "value": value,
                "unit": str(r[unit_col]).strip() if unit_col and pd.notna(r[unit_col]) else info.unit,
                "frequency": info.frequency,
                "base_year": base_year,
                "revision_date": parse_period(r[rev_col], "D") if rev_col else None,
                "source": info.source,
            }
        )
    if skipped:
        warnings.append(f"{skipped} row(s) without a usable date or value were skipped")
    if not rows:
        raise MacroFileError("no usable rows")
    # the same date twice in one file: the last one wins
    unique = {(r["series_id"], r["obs_date"], r["base_year"]): r for r in rows}
    return list(unique.values()), warnings


# ------------------------------------------------------------------ inbox
def read_inbox(folder: Path, catalog: dict[str, SeriesInfo], session=None) -> list[InboxItem]:
    items: list[InboxItem] = []
    if not folder.exists():
        log.info("Inbox %s does not exist; nothing to do", folder)
        return items
    for path in sorted(folder.glob("*")):
        if path.is_file() and path.suffix.lower() in {".csv", ".xlsx", ".xlsm", ".xls"}:
            items.append(
                InboxItem(path.name, path.read_bytes(), series_hint=series_from_name(path.name, catalog))
            )
    url_file = folder / "urls.txt"
    if url_file.exists():
        session = session or polite_session()
        for line in url_file.read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if len(parts) < 2 or parts[0].startswith("#"):
                continue
            series, url = parts[0].upper(), parts[1]
            try:
                payload = download_bytes(session, url)
            except Exception as exc:  # one bad link must not stop the rest
                log.warning("Could not download %s: %s", url, exc)
                continue
            name = url.rsplit("/", 1)[-1].split("?")[0] or f"{series}.csv"
            if not name.lower().endswith((".csv", ".xlsx", ".xlsm", ".xls")):
                name = f"{series}.csv"
            items.append(InboxItem(name, payload, url, series))
    return items


def run(force: bool = False, folder: Path | None = None, settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    folder = folder or inbox_dir()
    catalog = load_catalog()
    with track_run(PIPELINE, dt.date.today(), settings) as stats:
        items = read_inbox(folder, catalog)
        done = set() if force else existing_keys(RAW_TABLE, "file_sha256", settings)
        new = [i for i in items if i.sha256 not in done]

        records: list[dict] = []
        rejected: list[dict] = []
        for item in new:
            try:
                rows, warnings = standardise(item, catalog)
            except Exception as exc:
                rejected.append({"file": item.name, "reason": f"{type(exc).__name__}: {exc}"})
                continue
            for w in warnings:
                log.warning("%s: %s", item.name, w)
            uri = land_raw_file(
                SOURCE, dt.date.today(), f"{item.sha256[:12]}_{item.name}", item.payload, settings
            )
            now = dt.datetime.now(dt.UTC)
            for row in rows:
                row.update(file_sha256=item.sha256, source_file=uri, source_url=item.url, _loaded_at=now)
            records += rows
        stats.rows_extracted = len(records)
        loaded = (
            replace_keys(RAW_TABLE, pd.DataFrame(records), RAW_SCHEMA, "file_sha256", ["series_id"], settings)
            if records
            else 0
        )
        stats.rows_loaded = loaded
        stats.rows_rejected = len(rejected)
        for r in rejected:
            log.warning("Rejected %s: %s", r["file"], r["reason"])
        summary = {
            "inbox_files": len(items),
            "new_files": len(new),
            "rows_loaded": loaded,
            "skipped_existing": len(items) - len(new),
            "series": sorted({r["series_id"] for r in records}),
            "rejected": rejected,
        }
        log.info("Macro run: %s", summary)
        return summary


def _period_end(obs: dt.date, frequency: str) -> dt.date:
    months = {"M": 1, "Q": 3}.get(frequency)
    if not months:
        return obs
    total = obs.year * 12 + obs.month - 1 + months
    return dt.date(total // 12, total % 12 + 1, 1) - dt.timedelta(days=1)


def stale_series(
    latest: dict[str, tuple[dt.date, str]], today: dt.date, catalog_path: Path = CATALOG_PATH
) -> list[dict]:
    """Series whose newest value is older than its max_staleness_days (so dbt would stop carrying it).

    ``latest`` maps series_id -> (newest obs_date, frequency). Event series have no limit.
    """
    table = pd.read_csv(catalog_path)
    limits = {
        r.series_id: int(r.max_staleness_days) for r in table.itertuples() if pd.notna(r.max_staleness_days)
    }
    stale = []
    for series_id, (obs, frequency) in sorted(latest.items()):
        limit = limits.get(series_id)
        if limit is None:
            continue
        age = (today - _period_end(obs, frequency)).days
        if age > limit:
            stale.append({"series_id": series_id, "newest": obs, "age_days": age, "limit_days": limit})
    return stale


def check_freshness(today: dt.date | None = None, settings: Settings | None = None) -> dict:
    """Raise when a series with data in the warehouse has gone stale; return a small report."""
    from streaming.health import _query

    settings = settings or get_settings()
    today = today or dt.date.today()
    fq = f"{settings.raw_dataset}.{RAW_TABLE.split('.')[-1]}"
    if settings.warehouse_backend == "bigquery":
        fq = f"`{settings.gcp_project}.{fq}`"
    try:
        rows = _query(
            f"select series_id, max(obs_date), max(frequency) from {fq} group by series_id", settings
        )
    except Exception:
        return {"series": 0, "stale": []}
    stale = stale_series({r[0]: (r[1], r[2]) for r in rows}, today)
    if stale:
        raise RuntimeError(f"Stale macro series (save the newest release to the inbox): {stale}")
    return {"series": len(rows), "stale": []}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run", help="load new files from the inbox")
    run_p.add_argument("--force", action="store_true")
    run_p.add_argument("--inbox", type=Path)
    parse_p = sub.add_parser("parse", help="show how one file is understood")
    parse_p.add_argument("file", type=Path)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.command == "parse":
        catalog = load_catalog()
        item = InboxItem(
            args.file.name, args.file.read_bytes(), series_hint=series_from_name(args.file.name, catalog)
        )
        rows, warnings = standardise(item, catalog)
        print(
            json.dumps(
                {"rows": len(rows), "warnings": warnings, "first": rows[:3], "last": rows[-1:]},
                indent=2,
                default=str,
            )
        )
        return 0
    print(json.dumps(run(force=args.force, folder=args.inbox), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
