# Pipeline 2: Quarterly company financials

Status: **built and tested on synthetic XBRL fixtures.** Not yet run on real NSE XBRL files.

## Goal

Revenue, net profit, EPS and total debt for every Nifty 50 company, every quarter since January 2023, consolidated by default. Feeds `mart_valuation` (P/E) and `mart_top_growers` (YoY growth).

## How filings get in: the inbox

NSE's financial-results API (`/api/corporates-financial-results`, now on www.nseindia.in) returns **403 Access Denied** to scripts, even with browser headers. The project respects that block and does not try to get around it. Filings reach the pipeline through an inbox folder instead:

```
data/inbox/financials/            (FINANCIALS_INBOX_DIR)
├── INFY_20240930_consolidated.xml       XBRL saved from NSE in a browser (any name)
├── TCS_20240930_consolidated.pdf        PDF fallback: name must be SYMBOL_YYYYMMDD_basis.pdf
└── urls.txt                             optional: "SYMBOL <xbrl-url>" per line, downloaded if allowed
```

To add filings: on nseindia.in → Corporate Filings → Financial Results, search the company, open the XBRL link and save it into the inbox. Then run the pipeline (or wait for the DAG).

## Steps

```
inbox (XBRL / PDF / urls.txt)
  └─► SHA-256 per file; skip files already loaded (idempotent)
      └─► parse (lxml XBRL; pdfplumber fallback) ─► validate
          └─► land raw/financials/date=<quarter end>/<sha>_<file>
              └─► upsert raw.financial_results (key = file_sha256)
                  └─► dbt: stg_financial_results ─► fct_quarterly_financials
                                                      ├─► mart_top_growers
                                                      └─► mart_valuation (+ fct_daily_prices)
```

| Step | Where |
|---|---|
| XBRL parsing: contexts, reporting period, company vs bank template | `extractors/xbrl_parser.py` |
| PDF fallback (`source = 'pdf'`) | `xbrl_parser.parse_pdf_text` |
| Inbox, validation, landing, load, run log | `extractors/financial_results.py` |
| Key-based upsert (BigQuery MERGE-style transaction / DuckDB delete+insert) | `extractors/common/warehouse.replace_keys` |
| Schedule: 9 PM IST daily in results season, Mondays otherwise | `dags/financials_quarterly.py` |
| dbt runs when filings load (Airflow asset) | `dags/dbt_build.py` |

## Parsing rules

- Only the **current-quarter, non-dimensional** context is used. Filings also contain year-to-date values, last year's quarter and segment breakdowns; these are ignored.
- Reporting period comes from `DateOfStartOfReportingPeriod` / `DateOfEndOfReportingPeriod`; if missing, the latest ~3-month context is used and a warning is stored.
- Each metric has a list of candidate element names (see the top of `xbrl_parser.py`). Banks are detected by elements like `InterestEarned`; their revenue is interest earned. The element used for revenue is stored in `revenue_element`.
- Borrowings: `Borrowings`, or non-current + current borrowings, from the instant context at quarter end. Often absent in quarterly filings (balance sheets are half-yearly), so `total_debt` can be null.
- Shares outstanding = paid-up equity capital ÷ face value.
- The XML parser never resolves external entities or fetches from the network.

## dbt models

| Model | What it does |
|---|---|
| `stg_financial_results` | Types columns, maps old symbols, ranks versions (`version_rank = 1` is the latest filing per company, quarter and basis) |
| `fct_quarterly_financials` | One row per company per fiscal quarter: latest version, consolidated if available else standalone; `implied_eps`, `eps_check_diff_pct`, `available_from` (quarter end + 45 days, 60 for Q4) |
| `mart_top_growers` | YoY revenue and profit growth vs the same quarter last fiscal year, ranked per quarter; `is_latest_quarter` |
| `mart_valuation` | Daily P/E = close ÷ TTM EPS (last 4 consecutive quarters), using each TTM only from its `available_from` date, so there is no look-ahead |

## Quality checks

| Rule from the spec | Test |
|---|---|
| One row per company per quarter | `unique_combination` on `fct_quarterly_financials` |
| Revenue greater than zero | `tests/assert_revenue_positive.sql` |
| EPS ≈ profit ÷ shares (flag > 5%) | `tests/assert_eps_matches_profit_per_share.sql` (warn) |
| Restated results keep their version | `stg_financial_results.version_rank` / `versions`; raw keeps every file |
| Bad files never load | `validate()` rejects non-quarterly periods, missing symbol, no revenue and no profit; HTML "Access Denied" pages fail XML parsing |

## How to run

```bash
python -m extractors.financial_results parse path\to\filing.xml   # see what the parser extracts
python -m extractors.financial_results run                       # load new inbox files
python -m extractors.financial_results run --force               # reprocess everything
cd dbt && dbt build --profiles-dir . --target local --select +fct_quarterly_financials+
```

## Tests

- `tests/test_xbrl_parser.py`: context selection (ignores YTD and segment values), bank template, standalone flag, inferred period, rejects HTML/invalid XML, no external entity resolution, PDF text fallback.
- `tests/test_financial_results.py`: load once, `--force` without duplicates, bad files rejected, raw landing, `urls.txt`.
- Fixtures: `scripts/make_fixture_xbrl.py` writes 5 quarters × INFY, RELIANCE, HDFCBANK, a standalone filing and a restated one to `tests/fixtures/xbrl/`.
- dbt on fixtures: 67 nodes, 66 pass, 1 expected warning (Pipeline 1's sparse-dates check).

## Known gaps

- Element names are based on SEBI's in-capmkt taxonomy and are **not yet checked against real NSE XBRL files**. Run `parse` on 2–3 real filings (a company, a bank, an insurer) and adjust the candidate lists if a metric comes back empty.
- Getting filings is manual (browser download into the inbox) because NSE blocks scripts. If a source that allows automated access is found, it can write into the same inbox.
- PDF extraction is best-effort: first number on each line, units from "in crore/lakhs". Check `warnings` on PDF rows.
- `total_debt` is often null for quarters without a balance sheet.
- P/E is not split-adjusted until Pipeline 3.
- Insurance companies (HDFCLIFE, SBILIFE) use another template; revenue may need extra candidates.
