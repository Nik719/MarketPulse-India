"""Pipeline 4, producer: RSS feeds -> Kafka topic ``news.raw``.

Every ``NEWS_POLL_SECONDS`` (default 300) each feed is fetched politely (honest User-Agent,
ETag / If-Modified-Since, one request per feed per poll) and every new article is published as
one JSON event keyed by its canonical URL. Three layers keep duplicates out:

1. a persisted "seen" set (``data/state/news_seen.json``) so a restart does not re-publish,
2. Kafka log compaction on the topic (one message per key), and
3. the consumer's idempotent write keyed by ``article_id``.

A feed that blocks scripts (403/429) is logged and skipped until the next poll; nothing here tries
to get around it.

CLI:
  python -m streaming.news_producer run                  # poll forever
  python -m streaming.news_producer run --once           # one poll, then exit
  python -m streaming.news_producer from-file FILE.xml --source NAME   # publish a saved RSS file
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import html
import json
import logging
import re
import sys
import time
from pathlib import Path

import feedparser
import requests

from streaming.bus import Bus, KafkaBus, ensure_topic
from streaming.settings import StreamSettings, get_stream_settings
from streaming.urls import article_id, canonical_url

log = logging.getLogger(__name__)
TAG = re.compile(r"<[^>]+>")
SEEN_LIMIT = 20000


# ------------------------------------------------------------------ state
def load_state(settings: StreamSettings) -> dict:
    path = settings.state_dir / "news_seen.json"
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    state.setdefault("seen", [])
    state.setdefault("feeds", {})
    return state


def save_state(settings: StreamSettings, state: dict) -> None:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    state["seen"] = state["seen"][-SEEN_LIMIT:]
    (settings.state_dir / "news_seen.json").write_text(json.dumps(state), encoding="utf-8")


# ------------------------------------------------------------------ parsing
def clean_text(text: str | None, limit: int = 500) -> str:
    return re.sub(r"\s+", " ", html.unescape(TAG.sub(" ", text or ""))).strip()[:limit]


def entry_to_event(entry, source: str, fetched_at: dt.datetime) -> dict | None:
    link = (entry.get("link") or "").strip()
    title = clean_text(entry.get("title"), 300)
    if not link or not title:
        return None
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed:
        published = dt.datetime.fromtimestamp(calendar.timegm(parsed), dt.UTC)
        estimated = False
    else:  # no date in the feed: use the fetch time and say so
        published, estimated = fetched_at, True
    return {
        "article_id": article_id(link),
        "url": canonical_url(link),
        "title": title,
        "summary": clean_text(entry.get("summary") or entry.get("description")),
        "source": source,
        "published_at": published.isoformat(),
        "published_at_estimated": estimated,
        "produced_at": fetched_at.isoformat(),
    }


def events_from_feed_text(content: bytes | str, source: str, fetched_at: dt.datetime) -> list[dict]:
    parsed = feedparser.parse(content)
    events = [entry_to_event(e, source, fetched_at) for e in parsed.entries]
    return [e for e in events if e]


# ------------------------------------------------------------------ polling
def fetch_feed(session: requests.Session, name: str, url: str, state: dict, settings: StreamSettings):
    """Return the feed body, or None when unchanged, blocked or unreachable."""
    headers = {"User-Agent": settings.user_agent, "Accept": "application/rss+xml, application/xml, text/xml"}
    cache = state["feeds"].get(name, {})
    if cache.get("etag"):
        headers["If-None-Match"] = cache["etag"]
    if cache.get("modified"):
        headers["If-Modified-Since"] = cache["modified"]
    try:
        response = session.get(url, headers=headers, timeout=20)
    except requests.RequestException as exc:
        log.warning("%s: could not fetch (%s)", name, exc)
        return None
    if response.status_code == 304:
        return None
    if response.status_code in (401, 403, 429):
        log.warning(
            "%s: the site refused the request (HTTP %s); skipping until the next poll",
            name,
            response.status_code,
        )
        return None
    if not response.ok:
        log.warning("%s: HTTP %s", name, response.status_code)
        return None
    state["feeds"][name] = {
        "etag": response.headers.get("ETag"),
        "modified": response.headers.get("Last-Modified"),
    }
    return response.content


def publish_events(bus: Bus, events: list[dict], state: dict) -> int:
    seen = set(state["seen"])
    sent = 0
    for event in events:
        if event["article_id"] in seen:
            continue
        bus.produce(event["url"], json.dumps(event).encode())
        seen.add(event["article_id"])
        state["seen"].append(event["article_id"])
        sent += 1
    bus.flush()
    return sent


def poll_once(bus: Bus, settings: StreamSettings, session: requests.Session | None = None) -> dict:
    session = session or requests.Session()
    state = load_state(settings)
    summary = {"feeds": len(settings.feeds), "fetched": 0, "published": 0}
    for name, url in settings.feeds.items():
        body = fetch_feed(session, name, url, state, settings)
        if body is None:
            continue
        summary["fetched"] += 1
        events = events_from_feed_text(body, name, dt.datetime.now(dt.UTC))
        summary["published"] += publish_events(bus, events, state)
        save_state(settings, state)  # after the flush: a crash re-sends, never loses
    log.info("Poll finished: %s", summary)
    return summary


def publish_file(bus: Bus, path: Path, source: str, settings: StreamSettings) -> int:
    state = load_state(settings)
    events = events_from_feed_text(path.read_bytes(), source, dt.datetime.now(dt.UTC))
    sent = publish_events(bus, events, state)
    save_state(settings, state)
    return sent


# ------------------------------------------------------------------ CLI
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run")
    run_p.add_argument("--once", action="store_true")
    file_p = sub.add_parser("from-file")
    file_p.add_argument("file", type=Path)
    file_p.add_argument("--source", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    settings = get_stream_settings()
    ensure_topic(settings.bootstrap_servers, settings.topic)
    bus = KafkaBus(settings.bootstrap_servers, settings.topic, producer=True)
    if args.command == "from-file":
        print(f"published {publish_file(bus, args.file, args.source, settings)} article(s)")
        return 0
    session = requests.Session()
    while True:
        try:
            poll_once(bus, settings, session)
        except Exception:  # keep the stream alive; the next poll retries
            log.exception("Poll failed")
        if args.once:
            return 0
        time.sleep(settings.poll_seconds)


if __name__ == "__main__":
    sys.exit(main())
