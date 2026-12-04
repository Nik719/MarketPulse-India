import datetime as dt
import shutil
from pathlib import Path

import duckdb
import pytest

from extractors import corporate_actions as ca

FIXTURES = Path(__file__).parent / "fixtures" / "corporate_actions"


def types(purpose):
    return [a["action_type"] for a in ca.parse_purpose(purpose)]


def test_bonus_ratio():
    (a,) = ca.parse_purpose("Bonus 3:2")
    assert a["action_type"] == "bonus"
    assert (a["bonus_new_shares"], a["bonus_held_shares"]) == (3, 2)


def test_split_face_values():
    (a,) = ca.parse_purpose("Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 2/- Per Share")
    assert a["action_type"] == "split"
    assert (a["split_old_face_value"], a["split_new_face_value"]) == (10, 2)


def test_two_dividends_in_one_purpose():
    found = ca.parse_purpose("Interim Dividend - Rs 6.50 Per Share & Special Dividend - Rs 2.75 Per Share")
    assert [a["dividend_amount"] for a in found] == [6.5, 2.75]
    assert len({a["part"] for a in found}) == 2


def test_combined_bonus_and_dividend():
    assert types("Bonus 1:1 & Dividend - Rs 5 Per Share") == ["bonus", "dividend"]


def test_demerger_has_no_factor_parameters():
    (a,) = ca.parse_purpose("Demerger")
    assert a["action_type"] == "demerger"
    assert "split_old_face_value" not in a and "bonus_new_shares" not in a


def test_unknown_purpose_is_other():
    assert types("Annual General Meeting") == ["other"]


def test_split_with_same_face_value_is_rejected():
    assert ca._validate({"action_type": "split", "split_old_face_value": 5, "split_new_face_value": 5})


def test_dates():
    assert ca.parse_date("28-Oct-2024") == dt.date(2024, 10, 28)
    assert ca.parse_date("-") is None
    assert ca.parse_date(None) is None


def _rows(env, sql):
    con = duckdb.connect(str(env / "test.duckdb"), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


@pytest.fixture
def inbox(local_env):
    folder = local_env / "inbox"
    shutil.copytree(FIXTURES, folder)
    return folder


def test_run_loads_nifty_actions_only_and_is_idempotent(local_env, inbox):
    first = ca.run(folder=inbox)
    second = ca.run(folder=inbox)
    assert first["loaded"] == second["loaded"] == 7
    assert first["by_type"] == {"dividend": 3, "bonus": 1, "split": 1, "demerger": 1, "symbol_change": 1}
    assert len(first["rejected"]) == 1 and "TCS" in first["rejected"][0]["reason"]
    assert _rows(local_env, "select count(*) from raw.corporate_actions") == [(7,)]
    assert _rows(local_env, "select count(*) from raw.corporate_actions where symbol = 'SOMEOTHERCO'") == [
        (0,)
    ]


def test_ex_date_and_record_date_stay_separate(local_env, inbox):
    ca.run(folder=inbox)
    row = _rows(local_env, "select ex_date, record_date from raw.corporate_actions where symbol = 'HDFCBANK'")
    assert row == [(dt.date(2024, 12, 4), dt.date(2024, 12, 5))]


def test_all_symbols_option_keeps_other_companies(local_env, inbox):
    ca.run(folder=inbox, nifty_only=False)
    assert _rows(local_env, "select count(*) from raw.corporate_actions where symbol = 'SOMEOTHERCO'") == [
        (1,)
    ]


def test_missing_inbox_is_not_an_error(local_env):
    assert ca.run(folder=local_env / "nope")["loaded"] == 0


def test_bad_file_is_rejected_others_load(local_env, inbox):
    (inbox / "garbage.csv").write_text("a,b\n1,2\n")
    summary = ca.run(folder=inbox)
    assert summary["loaded"] == 7
    assert any(r["file"] == "garbage.csv" for r in summary["rejected"])
