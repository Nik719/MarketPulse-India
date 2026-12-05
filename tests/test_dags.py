"""DAG import checks. Skipped when Airflow is not installed (it runs in Docker and CI)."""

import sys
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

DAG_DIR = Path(__file__).resolve().parents[1] / "dags"
# Airflow puts the DAG folder on sys.path; do the same so `_common` and `assets` import.
sys.path.insert(0, str(DAG_DIR))


def test_dags_import_without_errors():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAG_DIR), include_examples=False)
    assert bag.import_errors == {}
    expected = {
        "prices_daily",
        "financials_quarterly",
        "corporate_actions",
        "news_sentiment_refresh",
        "macro_indicators",
        "dbt_build",
    }
    assert expected <= set(bag.dag_ids)


def test_prices_daily_has_retries_and_catchup():
    from airflow.models import DagBag

    dag = DagBag(dag_folder=str(DAG_DIR), include_examples=False).get_dag("prices_daily")
    assert dag.catchup is True
    assert dag.max_active_runs >= 1
    for task in dag.tasks:
        assert task.retries >= 1 or task.task_id == "is_trading_day"


def test_results_season_logic():
    import datetime as dt

    from financials_quarterly import in_results_season

    assert in_results_season(dt.date(2024, 10, 20))
    assert in_results_season(dt.date(2024, 11, 10))
    assert in_results_season(dt.date(2025, 5, 28))
    assert not in_results_season(dt.date(2024, 9, 15))
    assert not in_results_season(dt.date(2024, 11, 20))
