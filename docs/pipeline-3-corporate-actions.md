# Pipeline 3: Corporate actions

Status: **planned** (build plan day 6).

## Goal

Dividends, splits, bonus issues and name/symbol changes for Nifty 50 companies; full SCD Type 2 company history; split/bonus-adjusted prices so charts show no false crashes.

## Source

NSE corporate filings → Corporate Actions (JSON/CSV), plus NSE's name-change and symbol-change lists. Same browser-header rules as Pipeline 1.

## Schedule

Daily at 8:00 PM IST.

## Steps

1. Fetch corporate actions for Nifty 50 symbols.
2. Normalise the free-text subject into types: dividend, split (old → new face value), bonus (a:b), name change, symbol change.
3. Load into `raw.corporate_actions`, keeping ex-date and record date separate.
4. dbt snapshot `dbt/snapshots/dim_company_snapshot.sql` keeps SCD Type 2 history: when name, symbol or sector changes, the old row closes (`valid_to`) and a new one opens.
5. `dim_company` switches from the seed to the snapshot. `seeds/symbol_changes.csv` is replaced by real symbol-change data.
6. dbt builds `fct_adjusted_prices`: for each date, multiply prices by the product of factors of all splits/bonuses with a later ex-date.
   - Split from face value F_old to F_new: factor = F_new ÷ F_old
   - Bonus a:b (a new shares per b held): factor = b ÷ (a + b)

## Planned files

| File | Purpose |
|---|---|
| `extractors/corporate_actions.py` | Fetch and normalise actions |
| `dags/corporate_actions.py` | Daily DAG |
| `dbt/snapshots/dim_company_snapshot.sql` | SCD Type 2 |
| `dbt/models/marts/fct_adjusted_prices.sql` | Adjusted prices |
| `tests/test_corporate_actions.py` | Subject-parsing and factor tests |

## Quality checks

- Split and bonus ratios positive
- No overlapping `valid_from` / `valid_to` per company
- Adjusted prices never above unadjusted ones before a split
- Ex-dates and effective dates remain distinguishable

## Known cases to handle

- ZOMATO → ETERNAL (2025) and TATAMOTORS → TMPV after the Tata Motors demerger (2025); dates in the seed are approximate until this pipeline.
- Demergers (e.g. Tata Motors) are not simple splits; treat them separately.
