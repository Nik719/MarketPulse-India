# MarketPulse India

> **A unified data engineering platform for Indian listed companies and the broader economy**

MarketPulse India ingests, validates, and models market, financial, corporate-action, news, and macroeconomic data for the Nifty 50. It provides a reproducible local environment and a BigQuery star schema for timely analysis.

## Table of Contents

- [Project Overview](#project-overview)
- [Business Questions](#business-questions)
- [Architecture](#architecture)
- [Data Sources](#data-sources)
- [Data Pipelines](#data-pipelines)
- [Warehouse Model](#warehouse-model)
- [Platform Operations](#platform-operations)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Build Plan](#build-plan)
- [Interview Metrics](#interview-metrics)

## Project Overview

The project combines five independent ingestion pipelines in one analytical platform:

| Capability | Description |
|---|---|
| Scope | Nifty 50 companies, beginning January 2023 |
| History | Approximately three years of backfill data |
| Storage | Google Cloud Storage for raw files |
| Warehouse | BigQuery with raw, staging, and marts datasets |
| Transformation | dbt models, snapshots, and tests |
| Orchestration | Apache Airflow DAGs |
| Streaming | Kafka for business-news events |
| Delivery | Looker Studio or Power BI dashboard |

## Business Questions

- Which sectors performed best this quarter, and how did revenue and profit grow?
- How did bank and NBFC stocks respond to RBI repo-rate changes?
- Did changes in company news sentiment precede next-day stock returns?
- Which Nifty 50 companies showed the strongest year-on-year revenue growth?
- What is the current P/E ratio for each eligible company?

## Architecture

```mermaid
flowchart LR
    NSE["NSE / Corporate Filings"]
    RBI["RBI DBIE"]
    MOSPI["MoSPI eSankhyiki"]
    NEWS["Business News RSS"]

    GCS["Google Cloud Storage<br/>Raw landing zone"]
    RAW["BigQuery: raw"]
    STAGING["BigQuery: staging"]
    MARTS["BigQuery: marts"]
    DBT["dbt"]
    AIRFLOW["Apache Airflow"]
    KAFKA["Kafka"]
    DASH["Dashboard"]

    NSE --> GCS
    RBI --> GCS
    MOSPI --> GCS
    NEWS --> KAFKA
    GCS --> RAW
    KAFKA --> RAW
    RAW --> STAGING
    STAGING --> DBT
    DBT --> MARTS
    AIRFLOW --> GCS
    AIRFLOW --> DBT
    MARTS --> DASH
```

## Data Sources

All sources are public, although availability and access terms may change. The implementation should include a source-date and source-version column wherever series or filings are restated.

| Source | Pipeline | Format | Expected frequency | Implementation caution |
|---|---|---|---|---|
| NSE CM-UDiFF Common Bhavcopy | Daily market prices | Zipped CSV | Every trading day after close | Use NSE's current Common Bhavcopy format; browser headers or an approved NSE library may be required |
| NSE financial results | Quarterly financials | XBRL and PDF | Quarterly during results seasons | Integrated Filing financials may be used when available; banks and insurers can use different disclosures |
| NSE corporate actions | Corporate actions | CSV or JSON | When announced | Normalize dividends, splits, bonuses, mergers, symbol changes, and name changes |
| Business-news RSS feeds | News and sentiment | RSS/XML | Every few minutes | Publish headlines and permitted links only; use polite polling and identify the project in the user-agent |
| RBI Database on Indian Economy | Macro data | CSV or Excel | Daily/weekly as series requires | Repo and USD/INR data may differ in frequency and revision behavior |
| MoSPI eSankhyiki | Macro data | CSV/Excel/API | Monthly or quarterly | Preserve the CPI base year and series version; API access may require authentication |

> **Scope:** Focus on Nifty 50 constituents. Maintain a separate mapping for exchange symbols, corporate names, ISINs, and time-dependent company attributes.

## Data Pipelines

Every pipeline follows the same high-level contract:

1. **Extract** source data.
2. **Land** immutable raw files or events.
3. **Load** data into BigQuery.
4. **Validate** source and business rules.
5. **Transform** through dbt.
6. **Record** run metrics and publish freshness.

### 1. Daily Market Prices

**Schedule:** Weekdays at 7:00 PM IST, after the exchange bhavcopy is available.

1. Read the NSE trading calendar and skip weekends and exchange holidays.
2. Download the CM-UDiFF Common Bhavcopy ZIP.
3. Store the raw zip and extracted CSV under a date partition in GCS.
4. Load the selected date into `raw.nse_bhavcopy` using an append-and-replace or merge strategy.
5. Build `stg_prices` and `fct_daily_prices` in dbt.
6. Support backfills with a start-date and end-date parameter.

**Data-quality rules**

- More than 1,500 records on a complete market day
- One active record per symbol and trade date
- Close price is within the high/low range
- Volume and turnover are non-negative
- No duplicate symbol-date keys

**Interview skill:** Incremental batch loads, idempotent reruns, backfills, partitioning, and late-arriving data.

### 2. Quarterly Company Financials

**Schedule:** Daily during reporting seasons and weekly outside them.

1. Discover new NSE financial-result filings for Nifty 50 companies.
2. Parse XBRL data using `lxml` for revenue, net profit, EPS, debt, period, and standalone/consolidated status.
3. Fall back to PDF table extraction with `pdfplumber` when XBRL is unavailable.
4. Preserve source and extraction method on every record.
5. Load raw filings into `raw.financial_results`.
6. Build `fct_quarterly_financials`, selecting consolidated values by default.

**Data-quality rules**

- One effective record per company and fiscal period
- Positive revenue for normal operating companies
- EPS is consistent with net profit and shares outstanding within a documented tolerance
- Restated and superseded results retain their source version

**Interview skill:** Semi-structured parsing, format fallback, deduplication, and restatement handling.

### 3. Corporate Actions

**Schedule:** Daily at 8:00 PM IST.

1. Retrieve corporate actions for Nifty 50 symbols.
2. Normalize dividends, splits, bonuses, and company identity changes.
3. Load normalized records into `raw.corporate_actions`.
4. Use dbt snapshots to maintain SCD Type 2 company dimensions.
5. Build `fct_adjusted_prices` to create split/bonus-adjusted price history.

**Data-quality rules**

- Split and bonus ratios are positive
- Validity periods do not overlap for the same company version
- Adjusted prices maintain the intended relationship with the unadjusted series
- Effective dates and ex-dates remain distinguishable

**Interview skill:** Slowly changing dimensions and corporate-action-adjusted price calculations.

### 4. Business News and Sentiment

**Schedule:** Continuous; poll RSS sources every five minutes.

1. A Python producer reads configured RSS feeds.
2. It publishes unique headlines to the `news.raw` Kafka topic using the canonical article URL as the key.
3. A consumer maps headlines to companies by exact names and symbols from `dim_company`.
4. A FinBERT or equivalent model returns a sentiment score from -1 to +1.
5. The consumer writes micro-batches to `raw.news_events` in BigQuery.
6. dbt builds `fct_news_sentiment_daily` for daily headline counts and average sentiment.

**Data-quality rules**

- Canonical article URLs are unique
- Every event has a timestamp and source
- Kafka consumer lag remains below a defined threshold
- Low-confidence entity mappings are flagged rather than silently joined

**Interview skill:** Event streaming, producer/consumer design, deduplication, back-pressure, NLP integration, and retry semantics.

### 5. Macroeconomic Indicators

**Schedule:** Daily for suitable exchange-rate series, monthly or quarterly for RBI/MoSPI releases, and weekly for schedule checks.

1. Download RBI DBIE and MoSPI series.
2. Standardize each source into a long table:

   `series_id, date, value, unit, frequency, base_year`

3. Preserve source revision dates and refresh timestamps.
4. Build `fct_macro_indicators`.
5. Create a trading-day-aligned macro fact that carries lower-frequency observations forward only when appropriate.

**Data-quality rules**

- No unexplained gaps in regularly published series
- Every CPI observation records its base year
- Values fall within source-specific valid ranges
- Fetch failures trigger retries with exponential backoff

**Interview skill:** Mixed-frequency joins, versioned time series, API resilience, and forward-fill policies.

## Warehouse Model

The BigQuery warehouse contains three datasets:

| Dataset | Purpose |
|---|---|
| `raw` | Source-shaped data with load metadata |
| `staging` | Typed, renamed, standardized records |
| `marts` | Analysis-ready star-schema facts and dimensions |

### Dimensions

| Table | Grain | Key columns |
|---|---|---|
| `dim_company` | Company version | `company_key`, `symbol`, `name`, `sector`, `industry`, `valid_from`, `valid_to`, `is_current` |
| `dim_date` | Calendar day | `date_key`, `date`, `is_trading_day`, `fiscal_quarter`, `fiscal_year` |
| `dim_sector` | Sector | `sector_key`, `sector_name`, `nifty_index` |

### Facts

| Table | Grain | Key columns |
|---|---|---|
| `fct_daily_prices` | Company per trading day | `date_key`, `company_key`, `open`, `high`, `low`, `close`, `volume`, `traded_value` |
| `fct_adjusted_prices` | Company per trading day | `date_key`, `company_key`, `adj_close`, `adjustment_factor` |
| `fct_quarterly_financials` | Company per quarter | `company_key`, `fiscal_quarter`, `revenue`, `net_profit`, `eps`, `total_debt` |
| `fct_news_sentiment_daily` | Company per day | `date_key`, `company_key`, `headline_count`, `avg_sentiment` |
| `fct_macro_indicators` | Series per date | `date_key`, `series_id`, `value`, `unit`, `base_year` |

### dbt Mart Models

| Mart | Primary use |
|---|---|
| `mart_sector_performance` | Quarterly sector returns and financial growth |
| `mart_valuation` | Daily P/E using price divided by trailing twelve-month EPS |
| `mart_rate_impact` | Bank and NBFC returns around repo-rate changes |
| `mart_news_vs_price` | Daily sentiment compared with next-day returns |
| `mart_top_growers` | Nifty 50 ranking by year-on-year revenue growth |

## Platform Operations

### Orchestration

- One Airflow DAG per pipeline and a downstream `dbt_build` DAG
- Airflow datasets, sensors, or explicit task dependencies control downstream runs
- Re-running a date replaces or merges only that date's records
- Network tasks retry with exponential backoff
- Backfills use explicit date ranges and must avoid duplicate output

### Data Quality

- Standard dbt tests: `unique`, `not_null`, `relationships`, and `accepted_values`
- Custom tests for OHLC ranges, split ratios, overlapping dimensions, and macro-series gaps
- Optional Great Expectations validation before raw loads
- Failed validations stop downstream work and emit an alert

### CI/CD

Pull requests should run:

- Python linting with `ruff`
- Extractor and parser tests with `pytest`
- dbt parsing, building, and tests against a small fixture dataset
- Secret and dependency checks

The pull request must pass all required checks before merge.

### Monitoring

A `pipeline_runs` table should record:

- Pipeline name
- Logical data date
- Rows extracted, loaded, and rejected
- Start/end time and duration
- Status and error summary

Alerts should be sent to a team channel or email for failures and abnormal row-count or freshness changes.

### Cost Control

- Partition fact tables by date
- Cluster high-cardinality access keys such as symbol or company key
- Select only required columns
- Run backfills on bounded date ranges
- Use BigQuery dry-run estimates before expensive transformations

## Technology Stack

| Layer | Technology | Purpose |
|---|---|---|
| Language | Python 3.11 and SQL | Extraction, parsing, and transformations |
| Orchestration | Apache Airflow | Scheduling and dependency management |
| Streaming | Apache Kafka | Durable news-event transport |
| Raw storage | Google Cloud Storage | Immutable source-file landing |
| Warehouse | BigQuery | Serverless analytics warehouse |
| Transformation | dbt Core | SQL modeling, snapshots, tests, and documentation |
| Sentiment | FinBERT or an approved alternative | Finance-specific text scoring |
| CI/CD | GitHub Actions | Automated validation and deployment checks |
| Containers | Docker Compose | Reproducible local services |
| Dashboard | Looker Studio or Power BI | Portfolio-ready reporting |

## Repository Structure

```text
MarketPulse-India/
├── dags/
│   ├── prices_daily.py
│   ├── financials_quarterly.py
│   ├── corporate_actions.py
│   ├── macro_indicators.py
│   └── dbt_build.py
├── extractors/
│   ├── nse_bhavcopy.py
│   ├── xbrl_parser.py
│   ├── corporate_actions.py
│   └── macro_sources.py
├── streaming/
│   ├── news_producer.py
│   └── sentiment_consumer.py
├── dbt/
│   ├── models/staging/
│   ├── models/marts/
│   ├── snapshots/dim_company_snapshot.sql
│   └── tests/
├── tests/
├── docs/
├── .github/workflows/ci.yml
├── docker-compose.yml
├── .env.example
└── README.md
```

## Build Plan

| Day | Deliverable |
|---:|---|
| 1 | Create the repository, GCP project, storage bucket, BigQuery datasets, dbt profile, and Docker services |
| 2 | Implement NSE bhavcopy extraction and incremental loading |
| 3 | Build staging models, date/company dimensions, and daily-price fact tables |
| 4 | Publish the first dashboard page and GitHub Actions checks |
| 5 | Implement RBI/MoSPI ingestion and macro marts |
| 6 | Implement corporate actions, SCD Type 2 snapshots, and adjusted prices |
| 7 | Implement financial extraction and valuation/top-grower marts |
| 8 | Add Kafka, news streaming, entity matching, and sentiment aggregation |
| 9 | Add custom quality tests, run logging, alerts, and freshness monitoring |
| 10 | Finalize architecture documentation, screenshots, demo video, and README metrics |

## Interview Metrics

Record these measured values rather than estimates:

- Total rows in raw and mart datasets
- Daily run time for each pipeline
- Complete dbt test count and pass rate
- Full backfill duration
- Rows rejected and duplicate percentage
- Kafka consumer lag and end-to-end news latency
- BigQuery bytes scanned before and after partitioning
- Query cost and cache behavior

## Documentation

All project docs are in [docs/](docs/README.md):

| Doc | Contents |
|---|---|
| [1. PRD](docs/1.PRD.md) | Goals, scope, requirements, milestones |
| [2. Architecture](docs/2.ARCHITECTURE.md) | Components, orchestration, design decisions |
| [3. Database](docs/3.DATABASE.md) | Every table, column group and quality rule |
| [4. Setup](docs/4.SETUP.md) | Offline, Docker and GCP setup; secrets |
| [5. Testing & QA](docs/5.TESTING.md) | ruff, pytest, dbt tests, CI |
| [6. Debugging](docs/6.DEBUGGING.md) | NSE blocks, failed DAGs, backfills, dbt failures |
| [7. Agent rules](docs/7.AGENTS.md) | Rules for AI assistants working on this repo |

## Build Status

| Pipeline | Status | Docs |
|---|---|---|
| 1. Daily market prices | Built, tested on fixture data | [pipeline-1-prices.md](docs/pipeline-1-prices.md) |
| 2. Quarterly financials | Built, tested on fixture XBRL; real filings pending | [pipeline-2-financials.md](docs/pipeline-2-financials.md) |
| 3. Corporate actions | Built (verified on sample data) | [pipeline-3-corporate-actions.md](docs/pipeline-3-corporate-actions.md) |
| 4. News and sentiment | Built (verified against a real Kafka broker; feeds not tested live) | [pipeline-4-news-sentiment.md](docs/pipeline-4-news-sentiment.md) |
| 5. Macro indicators | Built on file input (verified on fixtures; no live RBI/MoSPI adapter) | [pipeline-5-macro.md](docs/pipeline-5-macro.md) |

### Quick start (offline, no cloud account)

```bash
pip install -r requirements-dev.txt
pytest
python scripts/load_fixtures.py
cd dbt && dbt build --profiles-dir . --target local --vars "{min_equity_symbols_per_day: 50}"
```

See [docs/4.SETUP.md](docs/4.SETUP.md) for Airflow, BigQuery and real NSE runs.
