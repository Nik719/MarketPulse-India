"""Parse NSE quarterly financial-result filings (XBRL, with a PDF fallback).

NSE results are filed in SEBI's ``in-capmkt`` XBRL taxonomy. One filing holds many
facts for many contexts: the current quarter, the year-to-date period, the
same quarter last year, and segment breakdowns (dimensional contexts). The parser:

1. reads every context (id, period start/end or instant, has dimensions?),
2. finds the reporting period from ``DateOfStartOfReportingPeriod`` /
   ``DateOfEndOfReportingPeriod`` (falls back to the latest ~3-month context),
3. takes each metric from the first matching element name, using only the
   current-period, non-dimensional context (instant context at period end for
   balance-sheet items such as borrowings).

Companies and banks use different templates, so each metric has a list of
candidate element names; the one used for revenue is recorded.

``parse_pdf_text`` is the fallback for filings without XBRL: it reads the first
number on the "Revenue from operations" / "Net profit" / "Basic EPS" lines and
marks the row ``source = 'pdf'``.
"""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import asdict, dataclass, field

from lxml import etree

PARSER_VERSION = "1.0"

XBRLI = "http://www.xbrl.org/2003/instance"

# Candidate element local-names per metric, most specific first.
REVENUE = ["RevenueFromOperations", "RevenueFromOperationsNet", "InterestEarned", "TotalIncome", "Income"]
NET_PROFIT = [
    "ProfitLossForPeriod",
    "ProfitLossForThePeriod",
    "NetProfitLossForThePeriod",
    "ProfitLossFromContinuingOperations",
]
NET_PROFIT_OWNERS = ["ProfitOrLossAttributableToOwnersOfParent", "ProfitLossAttributableToOwnersOfParent"]
EPS_BASIC = [
    "BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
    "BasicEarningsLossPerShareFromContinuingOperations",
    "BasicEarningsPerShareAfterExtraordinaryItems",
    "BasicEarningsPerShareBeforeExtraordinaryItems",
]
EPS_DILUTED = [
    "DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
    "DilutedEarningsLossPerShareFromContinuingOperations",
    "DilutedEarningsPerShareAfterExtraordinaryItems",
    "DilutedEarningsPerShareBeforeExtraordinaryItems",
]
BORROWINGS_TOTAL = ["Borrowings", "TotalBorrowings"]
BORROWINGS_PARTS = ["BorrowingsNoncurrent", "NoncurrentBorrowings", "BorrowingsCurrent", "CurrentBorrowings"]
PAID_UP = ["PaidUpValueOfEquityShareCapital"]
FACE_VALUE = ["FaceValueOfEquityShareCapital"]
BANK_MARKERS = {"InterestEarned", "InterestExpended", "Deposits", "GrossNonPerformingAssets"}


class XbrlParseError(ValueError):
    """The file is not a usable financial-results XBRL instance."""


@dataclass
class FinancialResult:
    symbol: str | None
    company_name: str | None
    period_start: dt.date
    period_end: dt.date
    is_consolidated: bool | None
    is_audited: bool | None
    template: str  # company | bank
    revenue: float | None
    revenue_element: str | None
    net_profit: float | None
    net_profit_owners: float | None
    eps_basic: float | None
    eps_diluted: float | None
    total_debt: float | None
    paid_up_capital: float | None
    face_value: float | None
    shares_outstanding: float | None
    source: str = "xbrl"
    parser_version: str = PARSER_VERSION
    warnings: list[str] = field(default_factory=list)

    def to_record(self) -> dict:
        rec = asdict(self)
        rec["warnings"] = "; ".join(self.warnings) or None
        return rec


@dataclass(frozen=True)
class _Context:
    start: dt.date | None
    end: dt.date | None
    instant: dt.date | None
    has_dims: bool


# ------------------------------------------------------------------ helpers
def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _date(text: str | None) -> dt.date | None:
    if not text:
        return None
    text = text.strip()
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%d-%b-%Y"):
        try:
            return dt.datetime.strptime(text[:11].strip(), fmt).date()
        except ValueError:
            continue
    return None


def _number(text: str | None) -> float | None:
    if text is None:
        return None
    cleaned = text.strip().replace(",", "")
    if cleaned in {"", "-", "NA", "N.A."}:
        return None
    if cleaned.startswith("(") and cleaned.endswith(")"):
        cleaned = "-" + cleaned[1:-1]
    try:
        return float(cleaned)
    except ValueError:
        return None


def _parse_tree(payload: bytes):
    parser = etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=True, remove_comments=True)
    try:
        return etree.fromstring(payload, parser)
    except etree.XMLSyntaxError as exc:
        raise XbrlParseError(f"not valid XML: {exc}") from exc


def _contexts(root) -> dict[str, _Context]:
    out = {}
    for ctx in root.iter(f"{{{XBRLI}}}context"):
        period = ctx.find(f"{{{XBRLI}}}period")
        if period is None:
            continue
        has_dims = (
            ctx.find(f".//{{{XBRLI}}}segment") is not None or ctx.find(f".//{{{XBRLI}}}scenario") is not None
        )
        out[ctx.get("id")] = _Context(
            start=_date(period.findtext(f"{{{XBRLI}}}startDate")),
            end=_date(period.findtext(f"{{{XBRLI}}}endDate")),
            instant=_date(period.findtext(f"{{{XBRLI}}}instant")),
            has_dims=has_dims,
        )
    return out


def _facts(root) -> dict[str, list[tuple[str, str]]]:
    """local-name -> [(contextRef, text)] for every fact in the instance."""
    facts: dict[str, list[tuple[str, str]]] = {}
    for el in root.iter():
        if not isinstance(el.tag, str):
            continue
        ctx = el.get("contextRef")
        if ctx is None:
            continue
        facts.setdefault(_local(el.tag), []).append((ctx, (el.text or "").strip()))
    return facts


# ------------------------------------------------------------------ parsing
def parse_xbrl(payload: bytes) -> FinancialResult:
    root = _parse_tree(payload)
    if _local(root.tag) != "xbrl":
        raise XbrlParseError(f"root element is {_local(root.tag)!r}, expected 'xbrl'")
    contexts = _contexts(root)
    facts = _facts(root)
    warnings: list[str] = []

    def plain(ctx_id: str) -> bool:
        c = contexts.get(ctx_id)
        return c is not None and not c.has_dims

    def first_text(names: list[str]) -> str | None:
        for name in names:
            for ctx_id, text in facts.get(name, []):
                if plain(ctx_id) and text:
                    return text
        return None

    # 1. reporting period
    start = _date(first_text(["DateOfStartOfReportingPeriod"]))
    end = _date(first_text(["DateOfEndOfReportingPeriod"]))
    if start is None or end is None:
        quarterly = [
            c
            for c in contexts.values()
            if c.start and c.end and not c.has_dims and 80 <= (c.end - c.start).days <= 100
        ]
        if not quarterly:
            raise XbrlParseError("cannot determine the reporting period")
        best = max(quarterly, key=lambda c: c.end)
        start, end = best.start, best.end
        warnings.append("reporting period inferred from contexts")

    duration_ids = {
        cid for cid, c in contexts.items() if not c.has_dims and c.start == start and c.end == end
    }
    instant_ids = {cid for cid, c in contexts.items() if not c.has_dims and c.instant == end}
    if not duration_ids:
        raise XbrlParseError(f"no non-dimensional context for {start}..{end}")

    def value(names: list[str], ids: set[str]) -> tuple[float | None, str | None]:
        for name in names:
            for ctx_id, text in facts.get(name, []):
                if ctx_id in ids:
                    num = _number(text)
                    if num is not None:
                        return num, name
        return None, None

    template = "bank" if BANK_MARKERS & facts.keys() else "company"
    revenue, revenue_el = value(REVENUE, duration_ids)
    net_profit, _ = value(NET_PROFIT, duration_ids)
    owners, _ = value(NET_PROFIT_OWNERS, duration_ids)
    eps_basic, _ = value(EPS_BASIC, duration_ids)
    eps_diluted, _ = value(EPS_DILUTED, duration_ids)

    any_ids = duration_ids | instant_ids
    debt, _ = value(BORROWINGS_TOTAL, any_ids)
    if debt is None:
        parts = [value([n], any_ids)[0] for n in BORROWINGS_PARTS]
        parts = [p for p in parts if p is not None]
        debt = sum(parts) if parts else None
    paid_up, _ = value(PAID_UP, any_ids)
    face, _ = value(FACE_VALUE, any_ids)
    shares = paid_up / face if paid_up and face else None

    nature = (first_text(["NatureOfReportStandaloneConsolidated"]) or "").lower()
    is_consolidated = True if "consolidated" in nature else False if "standalone" in nature else None
    audited_text = (first_text(["WhetherResultsAreAuditedOrUnaudited"]) or "").lower()
    is_audited = False if "unaudited" in audited_text else True if "audited" in audited_text else None

    for label, val in (("revenue", revenue), ("net_profit", net_profit), ("eps_basic", eps_basic)):
        if val is None:
            warnings.append(f"{label} not found")
    if is_consolidated is None:
        warnings.append("standalone/consolidated flag not found")

    return FinancialResult(
        symbol=(first_text(["Symbol", "NSESymbol"]) or None),
        company_name=first_text(["NameOfTheCompany", "NameOfCompany"]),
        period_start=start,
        period_end=end,
        is_consolidated=is_consolidated,
        is_audited=is_audited,
        template=template,
        revenue=revenue,
        revenue_element=revenue_el,
        net_profit=net_profit,
        net_profit_owners=owners,
        eps_basic=eps_basic,
        eps_diluted=eps_diluted,
        total_debt=debt,
        paid_up_capital=paid_up,
        face_value=face,
        shares_outstanding=shares,
        warnings=warnings,
    )


# ------------------------------------------------------------------ PDF fallback
UNIT_MULTIPLIERS = [
    (re.compile(r"(?:₹|rs\.?|inr)?\s*in\s*crores?", re.I), 1e7),
    (re.compile(r"(?:₹|rs\.?|inr)?\s*in\s*lakhs?", re.I), 1e5),
    (re.compile(r"(?:₹|rs\.?|inr)?\s*in\s*millions?", re.I), 1e6),
]
_NUM = r"\(?-?[\d,]+(?:\.\d+)?\)?"
PDF_LINES = {
    "revenue": re.compile(rf"revenue\s+from\s+operations[^\d(\-]*({_NUM})", re.I),
    "net_profit": re.compile(rf"net\s+profit[^\d(\-]*?(?:for\s+the\s+period)?[^\d(\-]*({_NUM})", re.I),
    "eps_basic": re.compile(rf"basic(?:\s*\([^)]*\))?[^\d(\-]*({_NUM})", re.I),
}


def parse_pdf_text(
    text: str,
    symbol: str,
    period_start: dt.date,
    period_end: dt.date,
    is_consolidated: bool | None = None,
) -> FinancialResult:
    """Best-effort extraction from the text of a results PDF (first number = current quarter)."""
    multiplier = 1.0
    for pattern, mult in UNIT_MULTIPLIERS:
        if pattern.search(text):
            multiplier = mult
            break
    found = {}
    for key, pattern in PDF_LINES.items():
        match = pattern.search(text)
        found[key] = _number(match.group(1)) if match else None
    warnings = [f"{k} not found in PDF" for k, v in found.items() if v is None]
    if multiplier == 1.0:
        warnings.append("amount unit not stated; assumed rupees")
    if is_consolidated is None:
        lowered = text.lower()
        is_consolidated = "consolidated" in lowered and "standalone" not in lowered[:2000]

    def scaled(v):
        return v * multiplier if v is not None else None

    return FinancialResult(
        symbol=symbol,
        company_name=None,
        period_start=period_start,
        period_end=period_end,
        is_consolidated=is_consolidated,
        is_audited=None,
        template="company",
        revenue=scaled(found["revenue"]),
        revenue_element="pdf:revenue from operations",
        net_profit=scaled(found["net_profit"]),
        net_profit_owners=None,
        eps_basic=found["eps_basic"],
        eps_diluted=None,
        total_debt=None,
        paid_up_capital=None,
        face_value=None,
        shares_outstanding=None,
        source="pdf",
        warnings=warnings,
    )


def parse_pdf(
    payload: bytes,
    symbol: str,
    period_start: dt.date,
    period_end: dt.date,
    is_consolidated: bool | None = None,
) -> FinancialResult:  # pragma: no cover - thin
    import io

    import pdfplumber

    with pdfplumber.open(io.BytesIO(payload)) as pdf:
        text = "\n".join((page.extract_text() or "") for page in pdf.pages[:6])
    return parse_pdf_text(text, symbol, period_start, period_end, is_consolidated)
