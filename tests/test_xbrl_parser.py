import datetime as dt
from pathlib import Path

import pytest

from extractors.xbrl_parser import XbrlParseError, parse_pdf_text, parse_xbrl

XBRL = Path(__file__).parent / "fixtures" / "xbrl"


def _parse(name):
    return parse_xbrl((XBRL / name).read_bytes())


def test_company_filing_uses_current_quarter_context_only():
    r = _parse("INFY_20240930_consolidated.xml")
    assert (r.symbol, r.period_start, r.period_end) == ("INFY", dt.date(2024, 7, 1), dt.date(2024, 9, 30))
    assert r.is_consolidated is True and r.is_audited is False
    assert r.template == "company" and r.revenue_element == "RevenueFromOperations"
    # the fixture also holds a year-to-date value (2x) and a segment value (0.4x): neither may be picked
    assert r.revenue == pytest.approx(411_324_200_000)
    assert r.eps_basic == pytest.approx(16.85)
    assert r.shares_outstanding == pytest.approx(4.15e9)
    assert r.total_debt == pytest.approx(r.revenue * 0.4, rel=1e-6)  # non-current + current
    assert r.warnings == []


def test_bank_filing_uses_bank_template():
    r = _parse("HDFCBANK_20240930_consolidated.xml")
    assert r.template == "bank"
    assert r.revenue_element == "InterestEarned"
    assert r.net_profit and r.net_profit > 0
    assert r.total_debt and r.total_debt > 0
    assert r.net_profit_owners is None


def test_standalone_flag():
    assert _parse("INFY_20240930_standalone.xml").is_consolidated is False


def test_period_inferred_when_period_facts_missing():
    xml = (XBRL / "INFY_20240930_consolidated.xml").read_text()
    xml = "\n".join(line for line in xml.splitlines() if "ReportingPeriod" not in line)
    r = parse_xbrl(xml.encode())
    assert r.period_end == dt.date(2024, 9, 30)
    assert "reporting period inferred from contexts" in r.warnings


def test_not_xml_is_rejected():
    with pytest.raises(XbrlParseError):
        parse_xbrl(b"<html>Access Denied</html")


def test_non_xbrl_root_is_rejected():
    with pytest.raises(XbrlParseError, match="root element"):
        parse_xbrl(b"<html><body>Access Denied</body></html>")


def test_external_entities_are_not_resolved(tmp_path):
    secret = tmp_path / "secret.txt"
    secret.write_text("TOPSECRET")
    payload = f"""<?xml version="1.0"?>
<!DOCTYPE x [<!ENTITY e SYSTEM "file://{secret}">]>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"><a contextRef="c">&e;</a></xbrli:xbrl>"""
    with pytest.raises(XbrlParseError):  # no contexts -> no period; and the entity is never read
        parse_xbrl(payload.encode())


PDF_TEXT = """
Statement of consolidated financial results for the quarter ended September 30, 2024
(Rs. in crore, except per share data)
Revenue from operations 41,764 40,986 38,994
Net profit for the period 6,516 6,374 6,215
Earnings per equity share
Basic (in Rs.) 15.71 15.38 15.01
"""


def test_pdf_text_fallback():
    r = parse_pdf_text(PDF_TEXT, "INFY", dt.date(2024, 7, 1), dt.date(2024, 9, 30), True)
    assert r.source == "pdf"
    assert r.revenue == pytest.approx(41_764 * 1e7)
    assert r.net_profit == pytest.approx(6_516 * 1e7)
    assert r.eps_basic == pytest.approx(15.71)
    assert r.warnings == []
