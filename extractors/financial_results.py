"""Pipeline 2: quarterly company financials (XBRL, with a PDF fallback).

NSE blocks scripted access to its financial-results API, so filings reach the
pipeline through an **inbox folder** (``FINANCIALS_INBOX_DIR``, default
``data/inbox/financials``):

* ``*.xml``  XBRL result files saved from NSE in a browser
* ``*.pdf``  result PDFs, for filings without XBRL. The file name must be
             ``SYMBOL_YYYYMMDD_consolidated.pdf`` or ``..._standalone.pdf``
             (YYYYMMDD = quarter end), because a PDF does not reliably state them
* ``urls.txt`` one XBRL link per line (``SYMBOL <url>`` or just ``<url>``);
             each is downloaded, if the host allows scripts

Each file is identified by its SHA-256, so a file is parsed and loaded once and
reprocessing it replaces its row (idempotent). Restated results are new files,
so they get new rows; dbt keeps the latest version per company and quarter.

CLI:
  python -m extractors.financial_results run            # process new inbox files
  python -m extractors.financial_results run --force    # reprocess everything
  python -m extractors.financial_results parse FILE.xml # print what the parser sees
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import logging
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from extractors.common.config import PROJECT_ROOT, Settings, get_settings
from extractors.common.http import build_session, download_bytes
from extractors.common.run_log import track_run
from extractors.common.storage import land_raw_file
from extractors.common.warehouse import existing_keys, replace_keys
from extractors.xbrl_parser import FinancialResult, XbrlParseError, parse_pdf, parse_xbrl

log = logging.getLogger(__name__)

PIPELINE = "financials_quarterly"
RAW_TABLE = "financial_results"
SOURCE = "financials"
PDF_NAME = re.compile(r"^(?P<symbol>[A-Z0-9&\-]+)_(?P<end>\d{8})_(?P<basis>consolidated|standalone)", re.I)

RAW_SCHEMA: list[tuple[str, str]] = [
    ("file_sha256", "STRING"),
    ("symbol", "STRING"),
    ("company_name", "STRING"),
    ("period_start", "DATE"),
    ("period_end", "DATE"),
    ("is_consolidated", "BOOL"),
    ("is_audited", "BOOL"),
    ("template", "STRING"),
    ("revenue", "FLOAT64"),
    ("revenue_element", "STRING"),
    ("net_profit", "FLOAT64"),
    ("net_profit_owners", "FLOAT64"),
    ("eps_basic", "FLOAT64"),
    ("eps_diluted", "FLOAT64"),
    ("total_debt", "FLOAT64"),
    ("paid_up_capital", "FLOAT64"),
    ("face_value", "FLOAT64"),
    ("shares_outstanding", "FLOAT64"),
    ("source", "STRING"),
    ("parser_version", "STRING"),
    ("warnings", "STRING"),
    ("source_file", "STRING"),
    ("source_url", "STRING"),
    ("_loaded_at", "TIMESTAMP"),
]


@dataclass
class InboxItem:
    name: str
    payload: bytes
    url: str | None = None
    symbol_hint: str | None = None

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.payload).hexdigest()


def inbox_dir() -> Path:
    configured = os.getenv("FINANCIALS_INBOX_DIR")
    return Path(configured) if configured else PROJECT_ROOT / "data" / "inbox" / "financials"


# ------------------------------------------------------------------ inbox
def read_inbox(folder: Path, session=None) -> list[InboxItem]:
    """Collect XBRL/PDF files and download any links listed in urls.txt."""
    items: list[InboxItem] = []
    if not folder.exists():
        log.info("Inbox %s does not exist; nothing to do", folder)
        return items
    for path in sorted(folder.glob("*")):
        if path.suffix.lower() in {".xml", ".xbrl", ".pdf"} and path.is_file():
            items.append(InboxItem(path.name, path.read_bytes(), symbol_hint=_symbol_from_name(path.name)))

    url_file = folder / "urls.txt"
    if url_file.exists():
        session = session or build_session()
        for line in url_file.read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if not parts or parts[0].startswith("#"):
                continue
            symbol, url = (parts[0].upper(), parts[1]) if len(parts) > 1 else (None, parts[0])
            try:
                payload = download_bytes(session, url)
            except Exception as exc:  # one bad link must not stop the rest
                log.warning("Could not download %s: %s", url, exc)
                continue
            items.append(InboxItem(url.rsplit("/", 1)[-1] or "filing.xml", payload, url, symbol))
    return items


def _symbol_from_name(name: str) -> str | None:
    match = PDF_NAME.match(name)
    return match.group("symbol").upper() if match else None


def parse_item(item: InboxItem) -> FinancialResult:
    if item.name.lower().endswith(".pdf"):
        match = PDF_NAME.match(item.name)
        if not match:
            raise XbrlParseError(f"PDF name {item.name!r} must look like SYMBOL_YYYYMMDD_consolidated.pdf")
        end = dt.datetime.strptime(match.group("end"), "%Y%m%d").date()
        start = (pd.Timestamp(end) - pd.offsets.QuarterBegin(startingMonth=1)).date()
        return parse_pdf(
            item.payload,
            match.group("symbol").upper(),
            start,
            end,
            match.group("basis").lower() == "consolidated",
        )
    result = parse_xbrl(item.payload)
    if not result.symbol and item.symbol_hint:
        result.symbol = item.symbol_hint
        result.warnings.append("symbol taken from file name")
    return result


def validate(result: FinancialResult) -> list[str]:
    """Reasons to reject a parsed filing (it is then logged and not loaded)."""
    problems = []
    if not result.symbol:
        problems.append("no symbol")
    if not 80 <= (result.period_end - result.period_start).days <= 100:
        problems.append(f"not a quarterly period ({result.period_start}..{result.period_end})")
    if result.revenue is None and result.net_profit is None:
        problems.append("neither revenue nor net profit found")
    return problems


# ------------------------------------------------------------------ pipeline
def run(force: bool = False, folder: Path | None = None, settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    folder = folder or inbox_dir()
    with track_run(PIPELINE, dt.date.today(), settings) as stats:
        items = read_inbox(folder)
        done = set() if force else existing_keys(RAW_TABLE, "file_sha256", settings)
        new = [i for i in items if i.sha256 not in done]
        stats.rows_extracted = len(new)

        records, rejected = [], []
        for item in new:
            try:
                result = parse_item(item)
            except Exception as exc:
                rejected.append({"file": item.name, "reason": f"{type(exc).__name__}: {exc}"})
                continue
            problems = validate(result)
            if problems:
                rejected.append({"file": item.name, "reason": "; ".join(problems)})
                continue
            uri = land_raw_file(
                SOURCE, result.period_end, f"{item.sha256[:12]}_{item.name}", item.payload, settings
            )
            rec = result.to_record()
            rec.update(
                file_sha256=item.sha256,
                symbol=result.symbol.upper(),
                source_file=uri,
                source_url=item.url,
                _loaded_at=dt.datetime.now(dt.UTC),
            )
            records.append(rec)

        loaded = (
            replace_keys(
                RAW_TABLE,
                pd.DataFrame(records),
                RAW_SCHEMA,
                "file_sha256",
                cluster_fields=["symbol"],
                settings=settings,
            )
            if records
            else 0
        )
        stats.rows_loaded = loaded
        stats.rows_rejected = len(rejected)
        for r in rejected:
            log.warning("Rejected %s: %s", r["file"], r["reason"])
        summary = {
            "inbox_files": len(items),
            "new": len(new),
            "loaded": loaded,
            "skipped_existing": len(items) - len(new),
            "rejected": rejected,
        }
        log.info("Financials run: %s", summary)
        return summary


# ------------------------------------------------------------------ CLI
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run", help="process new files in the inbox")
    run_p.add_argument("--force", action="store_true", help="reprocess files already loaded")
    run_p.add_argument("--inbox", type=Path, help="inbox folder (default FINANCIALS_INBOX_DIR)")
    parse_p = sub.add_parser("parse", help="parse one file and print the result")
    parse_p.add_argument("file", type=Path)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.command == "parse":
        item = InboxItem(
            args.file.name, args.file.read_bytes(), symbol_hint=_symbol_from_name(args.file.name)
        )
        print(json.dumps(parse_item(item).to_record(), indent=2, default=str))
        return 0
    summary = run(force=args.force, folder=args.inbox)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
