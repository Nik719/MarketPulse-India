# Pipeline 5: Macroeconomic indicators

Status: **built** on file-based input. Verified on fixture files (the repo-rate history is real, the other series are synthetic placeholders). No live RBI or MoSPI adapter exists yet, see "What is not built".

## Goal

Repo rate, USD/INR reference rate, CPI, IIP and GDP growth in one long table, plus a version aligned to trading days so it joins with daily prices, plus a study of bank and NBFC returns around repo-rate changes.

## Flow

```text
macro inbox (CSV / Excel, or links in urls.txt) --> extractors/macro_sources.py --> raw.macro_series
                                                                                         |
   dbt: stg_macro_series -> fct_macro_indicators -> fct_macro_trading_day
                                         \------> mart_rate_impact (with fct_adjusted_prices)
```

RBI, MoSPI and FBIL block or restrict scripted downloads (and were unreachable from the build environment), so the same inbox pattern as Pipelines 2 and 3 is used. Download the file yourself and drop it in `MACRO_INBOX_DIR` (default `data/inbox/macro`).

## Inbox files

- Name the file after a series in `dbt/seeds/macro_series_catalog.csv`, for example `REPO_RATE.csv`, `CPI_YOY_COMBINED_2024.xlsx` (longest matching prefix wins). A `series_id` column inside the file overrides the name.
- Needs a date column and a value column (names such as `date`, `month`, `quarter`, `period`, `value`, `rate`, `index` are recognised). Optional `base_year`, `unit`, `revision_date`.
- Title rows above the header (common in DBIE exports) are skipped.
- Dates: `2024-06-15`, `15-06-2024`, `Jun-2024`, `06/2024`. Monthly values are stored on the 1st of the month. Quarterly values use the Indian financial year (`Q1 FY2024-25` = Apr-Jun 2024) and are stored on the first day of the quarter.
- CPI, IIP and GDP **must** carry a base year (column in the file); a file without one is rejected, never guessed.
- Optional `urls.txt` in the inbox: lines of `SERIES_ID https://...` are downloaded politely (honest User-Agent, retries with backoff; a failing link is logged and skipped).
- Loading is keyed by the SHA-256 of the file. Re-running does nothing; a revised file is a new version and dbt uses the latest `revision_date` / load time per observation.

Check how a file is read before loading it:

```bash
python -m extractors.macro_sources parse data/inbox/macro/REPO_RATE.csv
python -m extractors.macro_sources run
```

## Series catalogue

`dbt/seeds/macro_series_catalog.csv`: unit, frequency (`D`, `EVENT`, `M`, `Q`), allowed range, `publication_lag_days` and `max_staleness_days` for REPO_RATE, USDINR_REF, CPI_YOY_COMBINED, CPI_INDEX_COMBINED, IIP_YOY, GDP_GROWTH_YOY. The lags are typical release delays (CPI about 12 days after month end); check them against the real release calendar before relying on them.

## dbt models

- `stg_macro_series`: latest version of each observation; adds `period_end` and `available_from` (= period end + publication lag).
- `fct_macro_indicators`: one row per series, period and base year. A rebased CPI therefore keeps both versions.
- `fct_macro_trading_day`: for each trading day (up to the last loaded price date) and series, the latest value that was already published that day (`available_from <= day`, so **no look-ahead**), carried forward only while it is fresh (`max_staleness_days`). The repo rate has no limit because the rate stays in force until it changes. `days_stale` shows the age.
- `mart_rate_impact`: for each repo-rate change and each Nifty 50 bank/NBFC (Financial Services with industry Private Sector Bank, Public Sector Bank, NBFC or Housing Finance): `return_5d_before` (close of day -1 vs day -6) and `return_5d_after` (close of day +4 vs day -1), using split-adjusted closes. Day 0 is the first trading day on or after the change; changes without prices within 7 days (before the price history) are left out.

## Quality checks

- `assert_macro_values_in_range`: every value inside its catalogue range.
- `assert_macro_base_year_recorded`: base year present where required.
- `assert_macro_monthly_series_have_no_gaps`: no missing month between first and last, per base year.
- Source and seed tests (not null, accepted frequencies, series exists in the catalogue).
- dbt unit tests: no look-ahead and staleness expiry in `fct_macro_trading_day`; the 5-day windows in `mart_rate_impact`.

## Airflow

`dags/macro_indicators.py`, daily at 19:30 IST: load the inbox (updates `RAW_MACRO`, which triggers `dbt_build`), then a freshness check that fails when a series with data has gone past its staleness limit. Airflow DAG tests were not run on the build machines.

## What is not built

- **No live RBI / MoSPI adapter.** The MoSPI CPI API needs an account and a token that lasts 15 minutes; the manual does not show the response field names, and no IIP or GDP API manuals were found. The RBI DBIE and FBIL pages were not reachable. Writing an adapter without seeing a real response would be guessing. If you want it: create a MoSPI account yourself, put the credentials in `.env`, and the response format can be checked first.
- The fixture CPI, IIP, GDP and USD/INR numbers are synthetic.
- CPI's move to the new 2024 base was not modelled beyond keeping `base_year` on every row.
