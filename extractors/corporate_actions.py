"""Pipeline 3: corporate actions (dividends, splits, bonus issues, symbol changes).

NSE blocks scripted access to its corporate-actions pages, so (like Pipeline 2) the
files reach the pipeline through an **inbox folder** (``CORPORATE_ACTIONS_INBOX_DIR``,
default ``data/inbox/corporate_actions``). Save these from nseindia.com in a browser:

* Corporate Filings > Corporate Actions > Download (.csv)   any file name
* the symbol-change list (.csv with OLD SYMBOL / NEW SYMBOL / DATE OF CHANGE)

Every ``*.csv`` in the folder is read on each run. Each row becomes one or more
typed actions with a stable ``action_id``, so reprocessing a file replaces its rows
and never duplicates them.

The free-text PURPOSE column is turned into typed actions, for example::

    "Bonus 1:1"                                   -> bonus      (1 new for 1 held)
    "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 2/- Per Share"
                                                  -> split      (10 -> 2)
    "Interim Dividend - Rs 5.5 Per Share"         -> dividend   (5.5)
    "Demerger"                                    -> demerger   (no automatic price factor)

Only the parameters are stored in ``raw.corporate_actions``; dbt turns them into
adjustment factors (``stg_corporate_actions``).

CLI:
  python -m extractors.corporate_actions run [--inbox DIR] [--all-symbols]
  python -m extractors.corporate_actions parse "Bonus 1:1 & Dividend - Rs 5 Per Share"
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
from pathlib import Path

import pandas as pd

from extractors.common.config import PROJECT_ROOT, Settings, get_settings
from extractors.common.run_log import track_run
from extractors.common.storage import land_raw_file
from extractors.common.warehouse import replace_keys

log = logging.getLogger(__name__)

PIPELINE = "corporate_actions"
RAW_TABLE = "corporate_actions"
SOURCE = "corporate_actions"
PARSER_VERSION = "1"

RAW_SCHEMA: list[tuple[str, str]] = [
    ("action_id", "STRING"),
    ("symbol", "STRING"),
    ("company_name", "STRING"),
    ("series", "STRING"),
    ("purpose", "STRING"),
    ("action_type", "STRING"),  # dividend | split | bonus | demerger | rights | symbol_change | other
    ("face_value", "FLOAT64"),
    ("ex_date", "DATE"),
    ("record_date", "DATE"),
    ("dividend_amount", "FLOAT64"),
    ("split_old_face_value", "FLOAT64"),
    ("split_new_face_value", "FLOAT64"),
    ("bonus_new_shares", "FLOAT64"),
    ("bonus_held_shares", "FLOAT64"),
    ("old_symbol", "STRING"),
    ("new_symbol", "STRING"),
    ("parser_version", "STRING"),
    ("source_file", "STRING"),
    ("_loaded_at", "TIMESTAMP"),
]

_CUR = r"(?:rs\.?|re\.?|inr|₹)?\s*"
_NUM = r"(\d+(?:\.\d+)?)"
SPLIT_RE = re.compile(
    rf"(?:split|sub[\s-]*division|consolidation).*?from\s*{_CUR}{_NUM}\D+?to\s*{_CUR}{_NUM}", re.I | re.S
)
BONUS_RE = re.compile(r"bonus.*?(\d+)\s*:\s*(\d+)", re.I | re.S)
DIVIDEND_RE = re.compile(rf"dividend[^&;,]*?{_CUR}{_NUM}", re.I)
DEMERGER_RE = re.compile(r"demerger|de-merger|spin[\s-]*off|scheme of arrangement|amalgamation", re.I)
RIGHTS_RE = re.compile(r"rights", re.I)

# column aliases seen in NSE downloads, after upper-casing and replacing spaces/dashes with "_"
COLUMN_ALIASES = {
    "symbol": {"SYMBOL", "SM_SYMBOL"},
    "company_name": {"COMPANY_NAME", "COMPANY", "SM_NAME", "NAME_OF_COMPANY"},
    "series": {"SERIES"},
    "purpose": {"PURPOSE", "SUBJECT"},
    "face_value": {"FACE_VALUE", "FV"},
    "ex_date": {"EX_DATE", "EXDATE", "EX_DATE_"},
    "record_date": {"RECORD_DATE", "RECORDDATE"},
    "old_symbol": {"OLD_SYMBOL", "PREVIOUS_SYMBOL", "SM_PREV_SYMBOL", "SM_OLD_SYMBOL"},
    "new_symbol": {"NEW_SYMBOL", "SM_NEW_SYMBOL"},
    "change_date": {"DATE_OF_CHANGE", "SM_DATE_OF_CHANGE", "EFFECTIVE_DATE", "CHANGE_DATE"},
}


def inbox_dir() -> Path:
    configured = os.getenv("CORPORATE_ACTIONS_INBOX_DIR")
    return Path(configured) if configured else PROJECT_ROOT / "data" / "inbox" / "corporate_actions"


# ------------------------------------------------------------------ parsing
def parse_purpose(purpose: str | None) -> list[dict]:
    """Turn a PURPOSE text into typed actions. Always returns at least one action.

    Each item has ``action_type``, a ``part`` label (used for the action id) and the
    parameters for that type. A single purpose can hold several actions.
    """
    text = (purpose or "").strip()
    found: list[dict] = []

    m = SPLIT_RE.search(text)
    if m:
        old, new = float(m.group(1)), float(m.group(2))
        found.append(
            {
                "action_type": "split",
                "part": "split",
                "split_old_face_value": old,
                "split_new_face_value": new,
            }
        )
    m = BONUS_RE.search(text)
    if m:
        new_shares, held = float(m.group(1)), float(m.group(2))
        found.append(
            {
                "action_type": "bonus",
                "part": "bonus",
                "bonus_new_shares": new_shares,
                "bonus_held_shares": held,
            }
        )
    for i, m in enumerate(DIVIDEND_RE.finditer(text), start=1):
        found.append(
            {"action_type": "dividend", "part": f"dividend{i}", "dividend_amount": float(m.group(1))}
        )
    if "dividend" in text.lower() and not any(f["action_type"] == "dividend" for f in found):
        found.append({"action_type": "dividend", "part": "dividend1", "dividend_amount": None})
    if DEMERGER_RE.search(text):
        found.append({"action_type": "demerger", "part": "demerger"})
    if RIGHTS_RE.search(text):
        found.append({"action_type": "rights", "part": "rights"})
    if not found:
        found.append({"action_type": "other", "part": "other"})
    return found


def _normalise_columns(df: pd.DataFrame) -> pd.DataFrame:
    renamed = {}
    for col in df.columns:
        key = re.sub(r"[\s\-/]+", "_", str(col).strip().upper()).strip("_")
        for target, aliases in COLUMN_ALIASES.items():
            if key in aliases:
                renamed[col] = target
    return df.rename(columns=renamed)


def parse_date(value) -> dt.date | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).strip()
    if text in {"", "-", "--", "nan", "NaT", "None"}:
        return None
    parsed = pd.to_datetime(text, dayfirst=True, errors="coerce")
    return None if pd.isna(parsed) else parsed.date()


def _number(value) -> float | None:
    try:
        text = str(value).replace(",", "").strip()
        return float(text) if text not in {"", "-", "nan", "None"} else None
    except ValueError:
        return None


def _action_id(*parts) -> str:
    return hashlib.sha1("|".join(str(p) for p in parts).encode()).hexdigest()


def nifty_symbols(project_root: Path = PROJECT_ROOT) -> set[str]:
    """Symbols to keep: Nifty 50 members (current and former) and any renamed symbols."""
    seeds = project_root / "dbt" / "seeds"
    symbols = set(pd.read_csv(seeds / "nifty50_companies.csv")["symbol"].str.upper())
    changes = pd.read_csv(seeds / "symbol_changes.csv")
    symbols |= set(changes["old_symbol"].str.upper()) | set(changes["new_symbol"].str.upper())
    return symbols


def parse_frame(df: pd.DataFrame, source_name: str) -> tuple[list[dict], list[dict]]:
    """Parse one downloaded table into (records, rejected rows)."""
    df = _normalise_columns(df)
    records: list[dict] = []
    rejected: list[dict] = []

    if {"old_symbol", "new_symbol"} <= set(df.columns):  # symbol-change list
        for _, row in df.iterrows():
            old, new = str(row["old_symbol"]).strip().upper(), str(row["new_symbol"]).strip().upper()
            when = parse_date(row.get("change_date"))
            if not old or not new or old == new or when is None:
                rejected.append(
                    {
                        "file": source_name,
                        "reason": f"bad symbol-change row: {old!r} -> {new!r}, {row.get('change_date')!r}",
                    }
                )
                continue
            records.append(
                {
                    "action_id": _action_id("symbol_change", old, new, when),
                    "symbol": new,
                    "company_name": row.get("company_name"),
                    "purpose": f"Symbol change {old} to {new}",
                    "action_type": "symbol_change",
                    "ex_date": when,
                    "old_symbol": old,
                    "new_symbol": new,
                }
            )
        return records, rejected

    missing = {"symbol", "purpose", "ex_date"} - set(df.columns)
    if missing:
        raise ValueError(f"{source_name}: missing columns {sorted(missing)}; found {list(df.columns)}")

    for _, row in df.iterrows():
        symbol = str(row["symbol"]).strip().upper()
        purpose = None if pd.isna(row["purpose"]) else str(row["purpose"]).strip()
        ex_date = parse_date(row["ex_date"])
        if not symbol or symbol == "NAN":
            continue
        if ex_date is None:
            rejected.append({"file": source_name, "reason": f"{symbol} has no ex-date: {purpose!r}"})
            continue
        for action in parse_purpose(purpose):
            problems = _validate(action)
            if problems:
                rejected.append(
                    {"file": source_name, "reason": f"{symbol} {ex_date}: {problems} in {purpose!r}"}
                )
                continue
            records.append(
                {
                    "action_id": _action_id(symbol, ex_date, action["part"], purpose),
                    "symbol": symbol,
                    "company_name": row.get("company_name"),
                    "series": row.get("series"),
                    "purpose": purpose,
                    "action_type": action["action_type"],
                    "face_value": _number(row.get("face_value")),
                    "ex_date": ex_date,
                    "record_date": parse_date(row.get("record_date")),
                    **{k: v for k, v in action.items() if k not in {"action_type", "part"}},
                }
            )
    return records, rejected


def _validate(action: dict) -> str | None:
    if action["action_type"] == "split":
        if action["split_old_face_value"] <= 0 or action["split_new_face_value"] <= 0:
            return "split face values must be positive"
        if action["split_old_face_value"] == action["split_new_face_value"]:
            return "split does not change the face value"
    if action["action_type"] == "bonus" and (
        action["bonus_new_shares"] <= 0 or action["bonus_held_shares"] <= 0
    ):
        return "bonus ratio must be positive"
    return None


# ------------------------------------------------------------------ pipeline
def run(
    folder: Path | None = None,
    nifty_only: bool = True,
    settings: Settings | None = None,
) -> dict:
    settings = settings or get_settings()
    folder = folder or inbox_dir()
    with track_run(PIPELINE, dt.date.today(), settings) as stats:
        files = sorted(folder.glob("*.csv")) if folder.exists() else []
        if not folder.exists():
            log.info("Inbox %s does not exist; nothing to do", folder)

        keep = nifty_symbols() if nifty_only else None
        records: list[dict] = []
        rejected: list[dict] = []
        for path in files:
            payload = path.read_bytes()
            try:
                df = pd.read_csv(path, dtype=str, encoding="utf-8-sig", skipinitialspace=True)
                parsed, bad = parse_frame(df, path.name)
            except Exception as exc:  # a bad file must not stop the others
                rejected.append({"file": path.name, "reason": f"{type(exc).__name__}: {exc}"})
                continue
            uri = land_raw_file(SOURCE, dt.date.today(), path.name, payload, settings)
            for rec in parsed:
                rec.update(source_file=uri)
            records += parsed
            rejected += bad
        stats.rows_extracted = len(records)

        if keep is not None:
            records = [r for r in records if r["symbol"] in keep or (r.get("old_symbol") or "") in keep]
        by_id = {r["action_id"]: r for r in records}  # same row in two files -> one row
        now = dt.datetime.now(dt.UTC)
        final = [{**r, "parser_version": PARSER_VERSION, "_loaded_at": now} for r in by_id.values()]

        loaded = (
            replace_keys(
                RAW_TABLE,
                pd.DataFrame(final),
                RAW_SCHEMA,
                "action_id",
                cluster_fields=["symbol"],
                settings=settings,
            )
            if final
            else 0
        )
        stats.rows_loaded = loaded
        stats.rows_rejected = len(rejected)
        for r in rejected:
            log.warning("Rejected %s: %s", r["file"], r["reason"])
        summary = {
            "files": len(files),
            "parsed": len(records),
            "loaded": loaded,
            "by_type": pd.Series([r["action_type"] for r in final]).value_counts().to_dict() if final else {},
            "rejected": rejected,
        }
        log.info("Corporate actions run: %s", summary)
        return summary


# ------------------------------------------------------------------ CLI
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run", help="load every CSV in the inbox")
    run_p.add_argument("--inbox", type=Path, help="inbox folder (default CORPORATE_ACTIONS_INBOX_DIR)")
    run_p.add_argument("--all-symbols", action="store_true", help="keep all companies, not only the Nifty 50")
    parse_p = sub.add_parser("parse", help="show how a PURPOSE text is understood")
    parse_p.add_argument("purpose")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.command == "parse":
        print(json.dumps(parse_purpose(args.purpose), indent=2))
        return 0
    print(json.dumps(run(folder=args.inbox, nifty_only=not args.all_symbols), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
