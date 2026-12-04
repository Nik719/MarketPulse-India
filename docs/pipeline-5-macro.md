# Pipeline 5: Macroeconomic indicators

Status: **planned** (build plan day 5).

## Goal

Repo rate, USD/INR reference rate, CPI inflation, IIP and GDP growth in one long table, plus a version aligned to trading days so it joins with daily prices.

## Sources

- RBI Database on Indian Economy (DBIE): repo rate, USD/INR reference rate (Excel/CSV).
- MoSPI eSankhyiki: CPI, IIP, GDP (CSV/Excel; API with login).
- CPI moved to a new base year (2024=100), so every row keeps its series version / base year.

## Schedule

Daily for USD/INR; monthly on the 13th for CPI (released on the 12th); weekly checks for repo-rate changes and quarterly GDP.

## Steps

1. Download each series with retries and backoff.
2. Standardise into `raw.macro_series`: `series_id, date, value, unit, frequency, base_year`, plus source revision date and refresh timestamp.
3. dbt builds `fct_macro_indicators`.
4. dbt builds a trading-day-aligned version that carries monthly/quarterly values forward to each trading day.
5. dbt builds `mart_rate_impact`: bank and NBFC returns 5 days before and after each repo-rate change.

## Planned files

| File | Purpose |
|---|---|
| `extractors/macro_sources.py` | One adapter per source (RBI DBIE, MoSPI) |
| `dags/macro_indicators.py` | Mixed-frequency schedule |
| `dbt/models/marts/fct_macro_indicators.sql` | Long table |
| `dbt/models/marts/fct_macro_trading_day.sql` | Forward-filled to trading days |
| `dbt/models/marts/mart_rate_impact.sql` | Repo-rate event study |
| `tests/test_macro_sources.py` | Parsing and standardisation tests |

## Quality checks

- No gaps in monthly series
- CPI base year recorded on every row
- Values inside sensible ranges (repo rate 0–15%)
- Fetch failures retry with exponential backoff

## Open questions

- MoSPI API access needs a login token (goes in `.env`).
- RBI DBIE download URLs change; may need a manual export as a fallback.
