import shutil
from pathlib import Path

import duckdb

from extractors import financial_results as fr

XBRL = Path(__file__).parent / "fixtures" / "xbrl"


def _inbox(tmp_path, names):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    for n in names:
        shutil.copy(XBRL / n, inbox / n)
    return inbox


def _rows(env):
    con = duckdb.connect(str(env / "test.duckdb"), read_only=True)
    try:
        return con.execute(
            "select symbol, period_end, is_consolidated from raw.financial_results order by 1, 2, 3"
        ).fetchall()
    finally:
        con.close()


def test_run_loads_new_files_once(local_env):
    inbox = _inbox(local_env, ["INFY_20240930_consolidated.xml", "HDFCBANK_20240930_consolidated.xml"])
    first = fr.run(folder=inbox)
    second = fr.run(folder=inbox)
    assert first["loaded"] == 2 and first["rejected"] == []
    assert second["loaded"] == 0 and second["skipped_existing"] == 2
    assert len(_rows(local_env)) == 2


def test_force_reprocesses_without_duplicates(local_env):
    inbox = _inbox(local_env, ["INFY_20240930_consolidated.xml"])
    fr.run(folder=inbox)
    again = fr.run(folder=inbox, force=True)
    assert again["loaded"] == 1
    assert len(_rows(local_env)) == 1


def test_bad_files_are_rejected_not_loaded(local_env):
    inbox = _inbox(local_env, ["INFY_20240930_consolidated.xml"])
    (inbox / "blocked.xml").write_text("<html>Access Denied</html>")
    (inbox / "badname.pdf").write_bytes(b"%PDF-1.4")
    summary = fr.run(folder=inbox)
    assert summary["loaded"] == 1
    assert sorted(r["file"] for r in summary["rejected"]) == ["badname.pdf", "blocked.xml"]


def test_raw_file_is_landed(local_env):
    inbox = _inbox(local_env, ["INFY_20240930_consolidated.xml"])
    fr.run(folder=inbox)
    landed = list((local_env / "lake" / "raw" / "financials" / "date=2024-09-30").iterdir())
    assert len(landed) == 1 and landed[0].name.endswith("INFY_20240930_consolidated.xml")


def test_missing_inbox_is_fine(local_env):
    assert fr.run(folder=local_env / "nope")["loaded"] == 0


def test_urls_file_downloads_links(local_env, monkeypatch):
    inbox = local_env / "inbox"
    inbox.mkdir()
    (inbox / "urls.txt").write_text("# comment\nINFY https://example.test/a/INFY.xml\n")
    payload = (XBRL / "INFY_20240930_consolidated.xml").read_bytes()
    monkeypatch.setattr(fr, "build_session", lambda: object())
    monkeypatch.setattr(fr, "download_bytes", lambda session, url: payload)
    items = fr.read_inbox(inbox)
    assert [(i.name, i.url, i.symbol_hint) for i in items] == [
        ("INFY.xml", "https://example.test/a/INFY.xml", "INFY")
    ]


def test_pdf_name_gives_quarter_dates():
    item = fr.InboxItem("TCS_20240930_consolidated.pdf", b"")
    match = fr.PDF_NAME.match(item.name)
    assert match and match.group("symbol") == "TCS"
