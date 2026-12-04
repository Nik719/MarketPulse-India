# Pipeline 3: Corporate actions

Status: **built**, verified on sample data (the NSE pages could not be tested with real files yet).

## Goal

Dividends, splits, bonus issues, demergers and symbol changes for Nifty 50 companies; SCD Type 2 company history; split/bonus-adjusted prices so charts show no false crashes.

## Source and the inbox

NSE blocks scripted access to its corporate-actions pages, so (like Pipeline 2) the files go through an inbox folder, `data/inbox/corporate_actions/` (override with `CORPORATE_ACTIONS_INBOX_DIR`). Save in a browser:

- Corporate Filings > Corporate Actions > download the CSV (columns SYMBOL, COMPANY NAME, SERIES, PURPOSE, FACE VALUE, EX-DATE, RECORD DATE, ...)
- NSE's symbol-change list (OLD SYMBOL, NEW SYMBOL, DATE OF CHANGE)

Every `*.csv` is read on each run. Rows for companies outside the Nifty 50 (current, former or renamed) are dropped unless you pass `--all-symbols`.

## Schedule

Daily at 8:00 PM IST (`dags/corporate_actions.py`). It skips when nothing loaded, so `dbt_build` only reruns when data changed.

## Flow

1. `extractors/corporate_actions.py` reads each CSV, lands the file in the raw zone, and turns the free-text PURPOSE into typed actions (`parse_purpose`):

   | PURPOSE text | Type | Stored parameters |
   |---|---|---|
   | `Bonus 1:1` | bonus | 1 new share per 1 held |
   | `Face Value Split (Sub-Division) - From Rs 10/- ... To Rs 2/- ...` | split | old and new face value |
   | `Interim Dividend - Rs 5.5 Per Share` | dividend | amount (one row per dividend in the text) |
   | `Demerger`, `Scheme of Arrangement` | demerger | none |
   | `Rights`, anything else | rights, other | none |

   One purpose can hold several actions (`Bonus 1:1 & Dividend ...`). Rows without an ex-date are rejected and logged.
2. `raw.corporate_actions` is loaded by `action_id` (hash of symbol, ex-date, part, purpose), so reruns replace rows and never duplicate. Ex-date and record date are separate columns.
3. dbt:
   - `stg_symbol_changes`: NSE symbol changes, with `seeds/symbol_changes.csv` as fallback.
   - `stg_corporate_actions`: typed rows and the adjustment factor.
   - `stg_adjustment_events`: splits and bonuses plus manual rows from `seeds/corporate_action_overrides.csv`.
   - `snapshots/dim_company_snapshot.sql`: SCD2 log of sector and industry.
   - `dim_company`: one row per company version.
   - `fct_adjusted_prices`.

## Adjustment formula

A price is multiplied by the factor of every event whose **ex-date is after** its trade date (the ex-date itself already trades at the new price). Volume is divided by the same factor.

- Split from face value F_old to F_new: factor = F_new / F_old
- Bonus a new shares per b held: factor = b / (a + b)
- Several events multiply (computed as `exp(sum(ln(factor)))`, valid on BigQuery and DuckDB).

Example: Reliance's 1:1 bonus (ex-date 28 Oct 2024) gives factor 0.5, so every price before that date is halved.

**Demergers are not splits.** They get no automatic factor. Work out the factor (price after / price before, adjusted for the spun-off value) and add it to `corporate_action_overrides.csv`; an override for the same company and ex-date replaces the NSE-derived factor. Tata Motors (TMPV, ex-date 14 Oct 2025) needs this.

## SCD Type 2 company history

`dim_company` has one row per company version with `valid_from` / `valid_to` (`9999-12-31` for the current one). `company_id` is the company's current symbol and stays the same across versions; `symbol` and `name` are what the company used in that period.

- A new version starts at a symbol/name change, dated from the symbol-change data (ZOMATO to ETERNAL on 2025-04-09; TATAMOTORS to TMPV on 2025-10-14, both still approximate until NSE's real files are loaded).
- A new version also starts when sector or industry changes. The snapshot detects that on the build where the change appears, so those versions are dated by the build day. The two histories are combined by intersecting their date ranges.
- Facts join on `company_id` and the date range, so a price from 2024 points at the ZOMATO version.
- One rename per company is supported.

## Files

| File | Purpose |
|---|---|
| `extractors/corporate_actions.py` | Read CSVs, parse PURPOSE, load `raw.corporate_actions` |
| `extractors/raw_tables.py` | Create empty raw tables so dbt can read them before the first load |
| `dags/corporate_actions.py` | Daily DAG; `dbt_build` also runs when its asset updates |
| `dbt/snapshots/dim_company_snapshot.sql` | Sector/industry SCD2 log |
| `dbt/models/staging/stg_{symbol_changes,corporate_actions,adjustment_events,company_current}.sql` | Typing, factors, events |
| `dbt/models/marts/dim_company.sql`, `fct_adjusted_prices.sql` | Dimension and adjusted prices |
| `dbt/seeds/corporate_action_overrides.csv` | Manual factors (empty to start) |
| `tests/test_corporate_actions.py`, `tests/fixtures/corporate_actions/` | Parser and loader tests, sample CSVs |

## Quality checks

| Check | Where |
|---|---|
| Split and bonus ratios positive | `assert_split_bonus_ratios_positive` |
| No overlapping validity periods per company | `assert_company_versions_do_not_overlap` |
| Exactly one current version per company | `assert_one_current_version_per_company` |
| Adjusted price never above the raw price (companies without reverse splits) | `assert_adjusted_not_above_unadjusted` |
| `action_id` unique, ex-date present, action type in the allowed list | source tests |

## Run it

```bash
python -m extractors.corporate_actions parse "Bonus 1:1 & Dividend - Rs 5 Per Share"   # check the parser
python -m extractors.corporate_actions run                                            # load the inbox
cd dbt && dbt build --profiles-dir .
```

On a warehouse built before this pipeline, rebuild the price fact once: `dbt build --select fct_daily_prices+ --full-refresh`.
