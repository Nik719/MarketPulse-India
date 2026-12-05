"""Assets (Airflow datasets) that connect producer DAGs to the dbt_build DAG."""

from airflow.sdk import Asset

RAW_PRICES = Asset("marketpulse://raw/nse_bhavcopy")
RAW_FINANCIALS = Asset("marketpulse://raw/financial_results")
RAW_CORPORATE_ACTIONS = Asset("marketpulse://raw/corporate_actions")
RAW_NEWS = Asset("marketpulse://raw/news_events")
RAW_MACRO = Asset("marketpulse://raw/macro_series")
