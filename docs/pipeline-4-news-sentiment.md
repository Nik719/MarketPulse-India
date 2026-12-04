# Pipeline 4: Business news and sentiment (streaming)

Status: **planned** (build plan day 8).

## Goal

Daily headline count and average sentiment per Nifty 50 company, to compare with next-day returns.

## Source

RSS feeds from business news sites (for example Economic Times and Business Standard markets sections). Headlines and links only; respect each site's terms; poll politely.

## Schedule

Continuous. The producer polls feeds every 5 minutes.

## Steps

1. `streaming/news_producer.py` reads new items and publishes each to Kafka topic `news.raw`, keyed by the canonical article URL (tracking parameters stripped) to prevent duplicates.
2. `streaming/sentiment_consumer.py` tags headlines to companies by matching names, symbols and aliases from `dim_company`. Low-confidence matches are flagged, not silently joined.
3. It scores sentiment from −1 to +1 (FinBERT, with a lightweight fallback for CI).
4. It writes micro-batches to `raw.news_events`, then commits Kafka offsets (at-least-once delivery + idempotent sink = effectively once).
5. dbt builds `fct_news_sentiment_daily` and `mart_news_vs_price`.

## Planned files

| File | Purpose |
|---|---|
| `streaming/news_producer.py` | RSS → Kafka |
| `streaming/sentiment_consumer.py` | Kafka → match → score → BigQuery/DuckDB |
| `docker-compose.yml` | Adds a Kafka broker (KRaft mode, no ZooKeeper) |
| `dbt/models/marts/fct_news_sentiment_daily.sql`, `mart_news_vs_price.sql` | Aggregates |
| `tests/test_news_*.py` | URL canonicalisation, entity matching, scoring |

## Quality checks

- No duplicate article links
- Every event has a timestamp and source
- Consumer lag stays under 10 minutes

## Open questions

- Which RSS feeds to use (check each site's terms first).
- FinBERT runs on CPU but is slow to load; decide whether to run it in its own container.
