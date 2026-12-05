"""Pipeline 4, consumer: Kafka ``news.raw`` -> match companies -> score -> warehouse.

Messages are handled in micro-batches (``NEWS_BATCH_SIZE`` messages or ``NEWS_BATCH_SECONDS``).
Delivery is at-least-once: offsets are committed only AFTER the batch is written, and the write
replaces rows by ``article_id``, so a crash and redelivery cannot create duplicates. Together that
is effectively-once processing.

A message that cannot be parsed goes to ``data/state/news_dead_letter.jsonl`` and is committed, so
one bad message never blocks the stream.

CLI:
  python -m streaming.sentiment_consumer run             # consume forever
  python -m streaming.sentiment_consumer run --once      # drain what is there, then exit
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
import time

import pandas as pd

from extractors.common.config import Settings, get_settings
from extractors.common.warehouse import replace_keys
from streaming.bus import Bus, KafkaBus, Message
from streaming.matching import CompanyMatcher
from streaming.sentiment import get_scorer
from streaming.settings import StreamSettings, get_stream_settings

log = logging.getLogger(__name__)

EVENTS_TABLE = "news_events"
MENTIONS_TABLE = "news_company_mentions"

EVENTS_SCHEMA: list[tuple[str, str]] = [
    ("article_id", "STRING"),
    ("url", "STRING"),
    ("title", "STRING"),
    ("summary", "STRING"),
    ("source", "STRING"),
    ("published_at", "TIMESTAMP"),
    ("published_at_estimated", "BOOL"),
    ("produced_at", "TIMESTAMP"),
    ("consumed_at", "TIMESTAMP"),
    ("sentiment_score", "FLOAT64"),
    ("sentiment_label", "STRING"),
    ("sentiment_model", "STRING"),
    ("n_companies", "INT64"),
    ("kafka_topic", "STRING"),
    ("kafka_partition", "INT64"),
    ("kafka_offset", "INT64"),
    ("_loaded_at", "TIMESTAMP"),
]
MENTIONS_SCHEMA: list[tuple[str, str]] = [
    ("mention_id", "STRING"),
    ("article_id", "STRING"),
    ("symbol", "STRING"),
    ("matched_alias", "STRING"),
    ("match_type", "STRING"),
    ("confidence", "STRING"),
    ("_loaded_at", "TIMESTAMP"),
]
REQUIRED = ("article_id", "url", "title", "source", "published_at")


def process_batch(
    messages: list[Message], matcher: CompanyMatcher, scorer, now: dt.datetime | None = None
) -> tuple[list[dict], list[dict], list[dict]]:
    """Pure function: messages -> (event rows, mention rows, dead letters)."""
    now = now or dt.datetime.now(dt.UTC)
    events: dict[str, dict] = {}
    mentions: list[dict] = []
    dead: list[dict] = []
    for msg in messages:
        try:
            body = json.loads(msg.value)
            missing = [f for f in REQUIRED if not body.get(f)]
            if missing:
                raise ValueError(f"missing fields {missing}")
            published = pd.to_datetime(body["published_at"], utc=True)
        except Exception as exc:
            dead.append(
                {
                    "offset": msg.offset,
                    "key": msg.key,
                    "error": str(exc),
                    "value": msg.value.decode("utf-8", "replace")[:500],
                }
            )
            continue
        text = f"{body['title']}. {body.get('summary') or ''}"
        found = matcher.match(text)
        score = scorer.score(body["title"], body.get("summary") or "")
        events[body["article_id"]] = {
            "article_id": body["article_id"],
            "url": body["url"],
            "title": body["title"],
            "summary": body.get("summary"),
            "source": body["source"],
            "published_at": published,
            "published_at_estimated": bool(body.get("published_at_estimated", False)),
            "produced_at": body.get("produced_at"),
            "consumed_at": now,
            "sentiment_score": score.score,
            "sentiment_label": score.label,
            "sentiment_model": score.model,
            "n_companies": len(found),
            "kafka_topic": msg.topic,
            "kafka_partition": msg.partition,
            "kafka_offset": msg.offset,
            "_loaded_at": now,
        }
        mentions = [m for m in mentions if m["article_id"] != body["article_id"]]  # a redelivered key
        for m in found:
            mentions.append(
                {
                    "mention_id": f"{body['article_id']}|{m.symbol}",
                    "article_id": body["article_id"],
                    "symbol": m.symbol,
                    "matched_alias": m.matched_alias,
                    "match_type": m.match_type,
                    "confidence": m.confidence,
                    "_loaded_at": now,
                }
            )
    return list(events.values()), mentions, dead


def write_batch(events: list[dict], mentions: list[dict], settings: Settings | None = None) -> int:
    if not events:
        return 0
    loaded = replace_keys(
        EVENTS_TABLE,
        pd.DataFrame(events),
        EVENTS_SCHEMA,
        "article_id",
        cluster_fields=["source"],
        settings=settings,
    )
    if mentions:
        replace_keys(
            MENTIONS_TABLE,
            pd.DataFrame(mentions),
            MENTIONS_SCHEMA,
            "article_id",
            cluster_fields=["symbol"],
            settings=settings,
        )
    return loaded


def _dead_letter(stream: StreamSettings, dead: list[dict]) -> None:
    stream.state_dir.mkdir(parents=True, exist_ok=True)
    with (stream.state_dir / "news_dead_letter.jsonl").open("a", encoding="utf-8") as fh:
        for item in dead:
            fh.write(json.dumps(item) + "\n")


def run_consumer(
    bus: Bus,
    stream: StreamSettings,
    matcher: CompanyMatcher | None = None,
    scorer=None,
    once: bool = False,
    settings: Settings | None = None,
) -> dict:
    matcher = matcher or CompanyMatcher()
    scorer = scorer or get_scorer(stream.sentiment_model)
    total = {"batches": 0, "messages": 0, "loaded": 0, "dead_letters": 0}
    while True:
        messages = bus.poll(stream.batch_size, stream.batch_seconds)
        if not messages:
            if once:
                return total
            continue
        events, mentions, dead = process_batch(messages, matcher, scorer)
        if dead:
            _dead_letter(stream, dead)
        loaded = write_batch(events, mentions, settings)
        bus.commit(messages)  # only after the write succeeded
        total["batches"] += 1
        total["messages"] += len(messages)
        total["loaded"] += loaded
        total["dead_letters"] += len(dead)
        lag = bus.lag()
        oldest = min((m.timestamp_ms for m in messages), default=0)
        age = max(0.0, time.time() - oldest / 1000) if oldest else 0.0
        log.info(
            "Batch: %s messages, %s loaded, %s dead, lag=%s, oldest message %.0fs old",
            len(messages),
            loaded,
            len(dead),
            lag,
            age,
        )
        if age > stream.lag_limit_seconds:
            log.warning("Consumer is %.0fs behind (limit %ss)", age, stream.lag_limit_seconds)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run")
    run_p.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    stream = get_stream_settings()
    bus = KafkaBus(stream.bootstrap_servers, stream.topic, group_id=stream.group_id)
    try:
        summary = run_consumer(bus, stream, once=args.once, settings=get_settings())
    except KeyboardInterrupt:
        summary = {}
    finally:
        bus.close()
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
