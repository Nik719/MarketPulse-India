# Pipeline 1: Daily market prices

Status: **built and tested against fixture data.** Not yet run against live NSE or BigQuery.

## What it does

```
NSE bhavcopy zip ──► raw/prices/date=YYYY-MM-DD/ (GCS or ./data/lake)
                 ──► raw.nse_bhavcopy (one date replaced per run)
                 ──► dbt: stg_prices ─► fct_daily_prices
                                       dim_date, dim_company, dim_sector
```

| Step | Where |
|---|---|
| Skip weekends and NSE holidays | `extractors/common/calendar.py`, `dbt/seeds/nse_holidays.csv` |
| Download (browser headers, cookie warm-up, retries with backoff) | `extractors/common/http.py` |
| UDiFF format, with legacy fallback for dates before 8 Jul 2024 | `extractors/nse_bhavcopy.py` |
| Pre-load validation (right date, required columns, not empty) | `nse_bhavcopy.validate` |
| Land raw zip + CSV | `extractors/common/storage.py` |
| Idempotent load (BigQuery partition `$YYYYMMDD` WRITE_TRUNCATE / DuckDB delete+insert) | `extractors/common/warehouse.py` |
| Run log row in `raw.pipeline_runs` | `extractors/common/run_log.py` |
| Schedule: weekdays 7:00 PM IST, catchup on, 6 retries with backoff | `dags/prices_daily.py` |
| dbt runs when prices land (Airflow asset) | `dags/dbt_build.py` |

## Design choices worth mentioning in interviews

- **Two backends.** `STORAGE_BACKEND=gcs|local` and `WAREHOUSE_BACKEND=bigquery|duckdb`. Production uses GCS + BigQuery; CI and offline work use local files + DuckDB. The same extractor code and the same dbt models run on both.
- **Idempotent reruns.** Every run replaces exactly one date. Running a date twice gives the same row count (tested in `tests/test_nse_bhavcopy.py`).
- **Format change handled.** NSE dropped the old bhavcopy on 8 July 2024. Earlier dates fall back to the legacy file, whose columns are mapped onto UDiFF names, so `raw.nse_bhavcopy` has one schema and `_source_format` records which file each row came from.
- **Raw stays raw.** Every source column is loaded as a string; typing happens in `stg_prices`.
- **Cost.** `raw.nse_bhavcopy` and `fct_daily_prices` are partitioned by date and clustered by symbol / company_key. dbt has a `maximum_bytes_billed` cap.
- **Incremental fact.** `fct_daily_prices` reprocesses the last 5 days on each run (`price_lookback_days`), so late or corrected files replace their dates. BigQuery uses `insert_overwrite` on partitions.
- **Symbol changes.** `stg_prices` maps old symbols to current ones (ZOMATO → ETERNAL, TATAMOTORS → TMPV) through `seeds/symbol_changes.csv`. Pipeline 3 adds NSE's symbol-change file (`stg_symbol_changes`, NSE wins over the seed) and SCD Type 2 history in `dim_company`.
- **Trading-day flag.** Inside the loaded range a day is a trading day when prices exist; outside it, the NSE holiday calendar decides.

## Data-quality checks

| Rule from the spec | Test |
|---|---|
| More than 1,500 symbols per day | `tests/assert_min_symbols_per_day.sql` (var `min_equity_symbols_per_day`) |
| No duplicate symbol + date | `unique_combination` on `stg_prices` and `fct_daily_prices` |
| Close between low and high | `tests/assert_close_within_high_low.sql` |
| No negative volumes | `tests/assert_no_negative_volume.sql` |
| Raw data is fresh | `dbt source freshness` (warn 30 h, error 4 days) |
| Weekdays with no prices | `tests/assert_trading_days_have_prices.sql` (warning) |

Plus `not_null`, `unique`, `accepted_values` and `relationships` tests on every model: 50 dbt nodes (4 seeds, 6 models, 40 tests).

## How to run it

### Offline, no cloud account (DuckDB)

```bash
python -m venv .venv && .venv\Scripts\activate          # Windows (source .venv/bin/activate elsewhere)
pip install -r requirements-dev.txt
pytest
python scripts/load_fixtures.py                          # loads 4 sample days into data/marketpulse.duckdb
cd dbt
dbt build --profiles-dir . --target local --vars "{min_equity_symbols_per_day: 50}"
```

### Real NSE data

```bash
python -m extractors.nse_bhavcopy run --date 2024-12-02
python -m extractors.nse_bhavcopy backfill --start 2023-01-01 --end 2024-12-31
```

With `STORAGE_BACKEND=gcs`, `WAREHOUSE_BACKEND=bigquery`, `GCP_PROJECT_ID` and a service-account key at `secrets/gcp-key.json`, the same commands land files in GCS and load BigQuery. Then `dbt build --profiles-dir . --target prod`.

### In Airflow

```bash
copy .env.example .env
docker compose up airflow-init
docker compose up -d
```

Open http://localhost:8080, unpause `prices_daily` and `dbt_build`. Catchup will run every missed weekday since `PRICES_START_DATE`.

## GCP setup checklist (Day 1 items that need your account)

1. Create a GCP project and note its ID.
2. Create bucket `gs://<your-bucket>` in `asia-south1`.
3. Create BigQuery datasets `raw`, `staging`, `marts` in `asia-south1`.
4. Create a service account with BigQuery Data Editor, BigQuery Job User and Storage Object Admin on the bucket; save its key as `secrets/gcp-key.json`.
5. Set `GCP_PROJECT_ID`, `GCS_BUCKET`, `STORAGE_BACKEND=gcs`, `WAREHOUSE_BACKEND=bigquery`, `DBT_TARGET=prod` in `.env`.

## Known gaps

- Not yet run against live NSE: this build environment could not reach nseindia.com, so the download path is tested with fakes and fixture files only.
- `seeds/nse_holidays.csv` has 2026 holidays only. Run `python -m extractors.common.calendar` to merge NSE's official list. Backfills treat an unexpected 404 as a holiday and log it, so older years still load.
- `seeds/nifty50_companies.csv` reflects the index after the 30 Sep 2026 rebalance (BSE in, Wipro out) and the earlier changes since Jan 2023. Check it against niftyindices.com.
- The symbol-change dates in `seeds/symbol_changes.csv` are approximate until Pipeline 3.
- Alerts only log for now; Telegram/email arrive with monitoring (Day 9).
