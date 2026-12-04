"""Generate small synthetic bhavcopy zips for tests and CI (no network needed).

Writes UDiFF files for 2-4 Dec 2024 and one legacy-format file for 2 Jan 2023
into tests/fixtures/bhavcopy/. Prices are random but deterministic and always
satisfy low <= open/close <= high. Symbols use the names NSE used on that date
(ZOMATO and TATAMOTORS in 2024), which exercises the symbol-change mapping.

    python scripts/make_fixture_bhavcopy.py
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
import random
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "tests" / "fixtures" / "bhavcopy"
SEED_FILE = ROOT / "dbt" / "seeds" / "nifty50_companies.csv"

UDIFF_HEADER = [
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
LEGACY_HEADER = [
    "SYMBOL",
    "SERIES",
    "OPEN",
    "HIGH",
    "LOW",
    "CLOSE",
    "LAST",
    "PREVCLOSE",
    "TOTTRDQTY",
    "TOTTRDVAL",
    "TIMESTAMP",
    "TOTALTRADES",
    "ISIN",
    "",
]

OTHER_EQUITIES = [f"SMALLCO{i:02d}" for i in range(1, 21)]
NON_EQUITY = [("GOI2033", "GS"), ("SGBDEC29", "GB"), ("ZEEL", "BE"), ("NHAI24", "N1")]
RENAMED_LATER = {"ETERNAL": "ZOMATO", "TMPV": "TATAMOTORS"}  # symbol used in Dec 2024


def symbols_for(day: dt.date) -> list[str]:
    with SEED_FILE.open(newline="", encoding="utf-8") as fh:
        nifty = [r["symbol"] for r in csv.DictReader(fh)]
    syms = []
    for s in nifty:
        if s == "BSE":
            syms.append(s)  # listed long before it joined the index
            continue
        syms.append(RENAMED_LATER.get(s, s) if day < dt.date(2025, 4, 1) else s)
    if day < dt.date(2023, 7, 13):
        syms = [s for s in syms if s != "LTIM"] + ["LTI"]
    if day > dt.date(2023, 7, 12):
        syms = [s for s in syms if s != "HDFC"]
    return syms + OTHER_EQUITIES


def isin_for(symbol: str) -> str:
    digits = int(hashlib.md5(symbol.encode()).hexdigest(), 16) % 10**6
    return f"INE{digits:06d}010"


def make_rows(day: dt.date, rng: random.Random):
    rows = []
    for sym in symbols_for(day):
        rows.append((sym, "EQ", *ohlc(rng)))
    for sym, series in NON_EQUITY:
        rows.append((sym, series, *ohlc(rng)))
    return rows


def ohlc(rng: random.Random):
    prev = round(rng.uniform(100, 5000), 2)
    open_ = round(prev * rng.uniform(0.98, 1.02), 2)
    close = round(prev * rng.uniform(0.97, 1.03), 2)
    high = round(max(open_, close) * rng.uniform(1.0, 1.02), 2)
    low = round(min(open_, close) * rng.uniform(0.98, 1.0), 2)
    volume = rng.randint(10_000, 5_000_000)
    value = round(volume * close, 2)
    trades = rng.randint(500, 90_000)
    return prev, open_, high, low, close, volume, value, trades


def udiff_zip(day: dt.date, rng: random.Random) -> tuple[str, bytes]:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(UDIFF_HEADER)
    for i, (sym, series, prev, o, h, low, c, vol, val, trades) in enumerate(make_rows(day, rng)):
        row = dict.fromkeys(UDIFF_HEADER, "")
        row.update(
            {
                "TradDt": day.isoformat(),
                "BizDt": day.isoformat(),
                "Sgmt": "CM",
                "Src": "NSE",
                "FinInstrmTp": "STK",
                "FinInstrmId": str(1000 + i),
                "ISIN": isin_for(sym),
                "TckrSymb": sym,
                "SctySrs": series,
                "FinInstrmNm": f"{sym} LIMITED",
                "OpnPric": o,
                "HghPric": h,
                "LwPric": low,
                "ClsPric": c,
                "LastPric": c,
                "PrvsClsgPric": prev,
                "SttlmPric": c,
                "TtlTradgVol": vol,
                "TtlTrfVal": val,
                "TtlNbOfTxsExctd": trades,
                "SsnId": "F1",
                "NewBrdLotQty": 1,
            }
        )
        writer.writerow([row[c] for c in UDIFF_HEADER])
    name = f"BhavCopy_NSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv"
    return name, buf.getvalue().encode()


def legacy_zip(day: dt.date, rng: random.Random) -> tuple[str, bytes]:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(LEGACY_HEADER)
    stamp = day.strftime("%d-%b-%Y").upper()
    for sym, series, prev, o, h, low, c, vol, val, trades in make_rows(day, rng):
        writer.writerow([sym, series, o, h, low, c, c, prev, vol, val, stamp, trades, isin_for(sym), ""])
    name = f"cm{day:%d}{day.strftime('%b').upper()}{day:%Y}bhav.csv"
    return name, buf.getvalue().encode()


def write_zip(name: str, payload: bytes) -> Path:
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"{name}.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        info = zipfile.ZipInfo(name, date_time=(2024, 1, 1, 0, 0, 0))  # stable bytes
        zf.writestr(info, payload)
    return path


def main() -> None:
    rng = random.Random(42)
    for day in (dt.date(2024, 12, 2), dt.date(2024, 12, 3), dt.date(2024, 12, 4)):
        print(write_zip(*udiff_zip(day, rng)))
    print(write_zip(*legacy_zip(dt.date(2023, 1, 2), rng)))


if __name__ == "__main__":
    main()
