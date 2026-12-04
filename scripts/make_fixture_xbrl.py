"""Generate small synthetic NSE-style XBRL result filings for tests and CI.

The files mimic the structure of real in-capmkt filings: a current-quarter
context, a year-to-date context, an instant context at period end and a
dimensional (segment) context, so the parser has to pick the right one.
Numbers are invented. Writes to tests/fixtures/xbrl/.

    python scripts/make_fixture_xbrl.py
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "tests" / "fixtures" / "xbrl"

QUARTERS = [  # (start, end)
    (dt.date(2023, 7, 1), dt.date(2023, 9, 30)),
    (dt.date(2023, 10, 1), dt.date(2023, 12, 31)),
    (dt.date(2024, 1, 1), dt.date(2024, 3, 31)),
    (dt.date(2024, 4, 1), dt.date(2024, 6, 30)),
    (dt.date(2024, 7, 1), dt.date(2024, 9, 30)),
]

# symbol -> (name, template, base revenue in INR, quarterly growth, margin, face value, shares)
COMPANIES = {
    "INFY": ("Infosys Limited", "company", 380e9, 0.02, 0.17, 5.0, 4.15e9),
    "RELIANCE": ("Reliance Industries Limited", "company", 2300e9, 0.01, 0.08, 10.0, 6.77e9),
    "HDFCBANK": ("HDFC Bank Limited", "bank", 700e9, 0.03, 0.22, 1.0, 7.6e9),
}

HEADER = """<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
  xmlns:in-capmkt="http://www.sebi.gov.in/xbrl/2023-12-31/in-capmkt"
  xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
  xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
  xmlns:link="http://www.xbrl.org/2003/linkbase"
  xmlns:xlink="http://www.w3.org/1999/xlink">
"""


def ctx_duration(cid, symbol, start, end, member=None):
    seg = ""
    if member:
        seg = (
            f'<xbrli:segment><xbrldi:explicitMember dimension="in-capmkt:SegmentsAxis">'
            f"{member}</xbrldi:explicitMember></xbrli:segment>"
        )
    return (
        f'<xbrli:context id="{cid}"><xbrli:entity><xbrli:identifier '
        f'scheme="http://www.nseindia.com">{symbol}</xbrli:identifier>{seg}</xbrli:entity>'
        f"<xbrli:period><xbrli:startDate>{start}</xbrli:startDate>"
        f"<xbrli:endDate>{end}</xbrli:endDate></xbrli:period></xbrli:context>\n"
    )


def ctx_instant(cid, symbol, day):
    return (
        f'<xbrli:context id="{cid}"><xbrli:entity><xbrli:identifier '
        f'scheme="http://www.nseindia.com">{symbol}</xbrli:identifier></xbrli:entity>'
        f"<xbrli:period><xbrli:instant>{day}</xbrli:instant></xbrli:period></xbrli:context>\n"
    )


def fact(name, ctx, value, unit="INR", decimals="-5"):
    if unit is None:
        return f'<in-capmkt:{name} contextRef="{ctx}">{value}</in-capmkt:{name}>\n'
    return (
        f'<in-capmkt:{name} contextRef="{ctx}" unitRef="{unit}" decimals="{decimals}">'
        f"{value}</in-capmkt:{name}>\n"
    )


def filing(symbol, qi, consolidated=True, restated_factor=1.0) -> str:
    name, template, base_rev, growth, margin, face, shares = COMPANIES[symbol]
    start, end = QUARTERS[qi]
    revenue = round(base_rev * (1 + growth) ** qi * restated_factor, -5)
    if not consolidated:
        revenue = round(revenue * 0.9, -5)
    profit = round(revenue * margin, -5)
    eps = round(profit / shares, 2)
    fy_start = dt.date(end.year if end.month >= 4 else end.year - 1, 4, 1)

    parts = [
        HEADER,
        ctx_duration("OneD", symbol, start, end),
        ctx_duration("FourD", symbol, fy_start, end),
        ctx_instant("OneI", symbol, end),
        ctx_duration("OneD_Seg1", symbol, start, end, member="in-capmkt:Segment1Member"),
        '<xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>\n',
        '<xbrli:unit id="INRPerShare"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>'
        "iso4217:INR</xbrli:measure></xbrli:unitNumerator><xbrli:unitDenominator>"
        "<xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unitDenominator></xbrli:divide>"
        "</xbrli:unit>\n",
        fact("Symbol", "OneI", symbol, unit=None),
        fact("NameOfTheCompany", "OneI", name, unit=None),
        fact("DateOfStartOfReportingPeriod", "OneD", start.isoformat(), unit=None),
        fact("DateOfEndOfReportingPeriod", "OneD", end.isoformat(), unit=None),
        fact(
            "NatureOfReportStandaloneConsolidated",
            "OneD",
            "Consolidated" if consolidated else "Standalone",
            unit=None,
        ),
        fact(
            "WhetherResultsAreAuditedOrUnaudited",
            "OneD",
            "Audited" if end.month == 3 else "Unaudited",
            unit=None,
        ),
    ]

    if template == "bank":
        parts += [
            fact("InterestEarned", "OneD", f"{revenue:.0f}"),
            fact("InterestEarned", "FourD", f"{revenue * 2:.0f}"),
            fact("OtherIncome", "OneD", f"{revenue * 0.15:.0f}"),
            fact("InterestExpended", "OneD", f"{revenue * 0.55:.0f}"),
            fact("ProfitLossForThePeriod", "OneD", f"{profit:.0f}"),
            fact("Borrowings", "OneI", f"{revenue * 9:.0f}"),
        ]
    else:
        parts += [
            fact("RevenueFromOperations", "OneD", f"{revenue:.0f}"),
            fact("RevenueFromOperations", "FourD", f"{revenue * 2:.0f}"),
            fact("RevenueFromOperations", "OneD_Seg1", f"{revenue * 0.4:.0f}"),
            fact("ProfitLossForPeriod", "OneD", f"{profit:.0f}"),
            fact("ProfitOrLossAttributableToOwnersOfParent", "OneD", f"{profit * 0.98:.0f}"),
            fact("BorrowingsNoncurrent", "OneI", f"{revenue * 0.3:.0f}"),
            fact("BorrowingsCurrent", "OneI", f"{revenue * 0.1:.0f}"),
        ]
    parts += [
        fact(
            "BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
            "OneD",
            f"{eps:.2f}",
            unit="INRPerShare",
            decimals="2",
        ),
        fact(
            "DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
            "OneD",
            f"{eps * 0.995:.2f}",
            unit="INRPerShare",
            decimals="2",
        ),
        fact("PaidUpValueOfEquityShareCapital", "OneI", f"{shares * face:.0f}"),
        fact("FaceValueOfEquityShareCapital", "OneI", f"{face:.0f}", decimals="0"),
        "</xbrli:xbrl>\n",
    ]
    return "".join(parts)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for symbol in COMPANIES:
        for qi, (_, end) in enumerate(QUARTERS):
            path = OUT / f"{symbol}_{end:%Y%m%d}_consolidated.xml"
            path.write_text(filing(symbol, qi), encoding="utf-8")
            print(path.name)
    # a standalone filing and a restated (revised) consolidated filing for INFY's last quarter
    (OUT / "INFY_20240930_standalone.xml").write_text(filing("INFY", 4, consolidated=False), encoding="utf-8")
    (OUT / "restated" / "").mkdir(exist_ok=True)
    (OUT / "restated" / "INFY_20240930_consolidated_revised.xml").write_text(
        filing("INFY", 4, restated_factor=1.01), encoding="utf-8"
    )
    print("standalone + restated written")


if __name__ == "__main__":
    main()
