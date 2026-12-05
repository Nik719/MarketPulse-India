# Pipeline 4: Business news and sentiment (streaming)

Status: **built**. Verified against a real single-node Kafka broker with the sample feeds; the live RSS sites were not reachable from the build environment, so feed URLs are untested.

## Goal

Daily headline count and average sentiment per Nifty 50 company, to compare with next-day returns.

## Flow

```text
RSS feeds --> news_producer --> Kafka topic news.raw --> sentiment_consumer --> raw.news_events
(every 5 min)  (dedupe by URL)   (compacted, key = URL)   match + score          raw.news_company_mentions
                                                                                      |
                                              dbt: stg_news_* -> fct_news_sentiment_daily -> mart_news_vs_price
```

1. **Producer** (`streaming/news_producer.py`). Polls each feed every `NEWS_POLL_SECONDS` (300). One request per feed per poll, honest User-Agent, ETag / If-Modified-Since. A feed that answers 403/429 is skipped until the next poll; nothing tries to get around it. Each new article becomes one JSON event keyed by its canonical URL (tracking parameters, `www.`, trailing slash and fragments removed). Producer settings: idempotence on, `acks=all`.
2. **Topic** `news.raw`: log compaction keeps one message per URL key.
3. **Consumer** (`streaming/sentiment_consumer.py`). Reads micro-batches (50 messages or 10 s), matches companies, scores sentiment, writes both raw tables by `article_id`, and only then commits the Kafka offsets. At-least-once delivery plus an idempotent write means effectively-once: a crash before the commit just redelivers the batch and overwrites the same rows. Unparseable messages go to `data/state/news_dead_letter.jsonl` and are committed so they never block the stream.
4. **Matching** (`streaming/matching.py`). Symbols in capitals, company names, `dbt/seeds/company_aliases.csv`, and old names (Zomato maps to ETERNAL). Longest alias wins and its text is masked ("HDFC Bank" is not also "HDFC"). Confidence is `high` for symbols, full names and hand-written aliases, and `low` for ambiguous words (BSE, Eternal, Titan, Trent, HDFC) and auto-derived first words. Low matches are stored and flagged, never counted silently.
5. **Sentiment** (`streaming/sentiment.py`), from -1 to +1. Default is a finance word list with negation and phrases such as "record low" (no downloads, deterministic, used in CI). `SENTIMENT_MODEL=finbert` uses ProsusAI/finbert (score = P(positive) - P(negative)); it needs `requirements-nlp.txt` and was **not** run here. If it cannot load, the consumer falls back to the lexicon.
6. **dbt**:
   - `stg_news_events`, `stg_news_mentions`: deduplicated; `news_date` is the IST date.
   - `fct_news_sentiment_daily`: headline count and average sentiment per company per day from high-confidence mentions; low-confidence ones in `low_confidence_count`.
   - `mart_news_vs_price`: daily sentiment beside the next trading day's split-adjusted return (and the same-day return). News on a weekend or holiday pairs with the next trading day.
7. **Airflow** (`dags/news_sentiment_refresh.py`, hourly): fails when an article took longer than 10 minutes from producer to warehouse, and updates the `RAW_NEWS` asset when new articles arrived so `dbt_build` runs.

## Running it

```bash
docker compose --profile streaming up -d        # kafka + news-producer + sentiment-consumer
python -m streaming.news_producer from-file saved_feed.xml --source my-feed   # publish a saved RSS file
python -m streaming.sentiment_consumer run --once                             # drain the topic, then exit
python scripts/load_fixtures.py                 # offline: sample feeds on an in-memory bus
```

Default feeds are listed in `streaming/settings.py` (Economic Times, Business Standard and Livemint market feeds). **Check each site's terms before enabling them**; replace them with `NEWS_FEEDS`. The project stores headlines, short summaries and links only.

## Files

| File | Purpose |
|---|---|
| `streaming/news_producer.py` | RSS to Kafka |
| `streaming/sentiment_consumer.py` | Kafka to match, score, warehouse |
| `streaming/bus.py` | `KafkaBus` (confluent-kafka) and `MemoryBus` (tests, offline) |
| `streaming/matching.py`, `sentiment.py`, `urls.py`, `settings.py`, `health.py` | Matching, scoring, URL keys, config, monitoring |
| `dags/news_sentiment_refresh.py` | Hourly lag check and dbt hand-off |
| `docker-compose.yml` | `kafka` (KRaft), `news-producer`, `sentiment-consumer` under the `streaming` profile |
| `dbt/seeds/company_aliases.csv` | Hand-written aliases |
| `dbt/models/staging/stg_news_*.sql`, `dbt/models/marts/fct_news_sentiment_daily.sql`, `mart_news_vs_price.sql` | Models |
| `tests/test_news_pipeline.py`, `tests/fixtures/news/` | Tests and invented sample feeds |

## Quality checks

| Check | Where |
|---|---|
| No duplicate article links | `unique` on `article_id` and `url` (source tests); canonical URL key |
| Every event has a timestamp and source | `not_null` source tests; the producer marks missing dates with `published_at_estimated` |
| Lag under 10 minutes | `assert_news_lag_under_10_minutes` (warn); hourly DAG fails; the consumer logs lag and age per batch |
| Sentiment within [-1, 1] | `assert_news_sentiment_in_range` |

## Limits to know

- Sentiment from a word list is crude. It is good for testing the pipeline, not for trading; FinBERT is the intended upgrade.
- The lag measured is producer to warehouse. Time between publication and the next poll (up to 5 minutes) is not included.
- One partition, one consumer: enough for a handful of feeds. More feeds would mean more partitions and consumers in the same group.
- A reprocessed article that now matches no company leaves its old mention rows in place.
