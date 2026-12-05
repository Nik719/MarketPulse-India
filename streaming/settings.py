"""Streaming settings, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from extractors.common.config import PROJECT_ROOT

# Feeds are not verified from this project's build environment; check each site's terms before
# enabling it, and replace the list with NEWS_FEEDS ("name=url" pairs separated by commas).
DEFAULT_FEEDS = {
    "economic-times-markets": "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms",
    "business-standard-markets": "https://www.business-standard.com/rss/markets-106.rss",
    "livemint-markets": "https://www.livemint.com/rss/markets",
}


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value not in (None, "") else default


def parse_feeds(text: str) -> dict[str, str]:
    feeds = {}
    for part in text.split(","):
        if "=" in part:
            name, url = part.split("=", 1)
            feeds[name.strip()] = url.strip()
    return feeds


@dataclass(frozen=True)
class StreamSettings:
    bootstrap_servers: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"))
    topic: str = field(default_factory=lambda: _env("NEWS_TOPIC", "news.raw"))
    group_id: str = field(default_factory=lambda: _env("NEWS_CONSUMER_GROUP", "sentiment-consumer"))
    poll_seconds: int = field(default_factory=lambda: int(_env("NEWS_POLL_SECONDS", "300")))
    batch_size: int = field(default_factory=lambda: int(_env("NEWS_BATCH_SIZE", "50")))
    batch_seconds: float = field(default_factory=lambda: float(_env("NEWS_BATCH_SECONDS", "10")))
    sentiment_model: str = field(default_factory=lambda: _env("SENTIMENT_MODEL", "lexicon"))
    lag_limit_seconds: int = field(default_factory=lambda: int(_env("NEWS_LAG_LIMIT_SECONDS", "600")))
    state_dir: Path = field(
        default_factory=lambda: Path(_env("NEWS_STATE_DIR", str(PROJECT_ROOT / "data" / "state")))
    )
    feeds: dict = field(
        default_factory=lambda: parse_feeds(os.getenv("NEWS_FEEDS", "")) or dict(DEFAULT_FEEDS)
    )
    user_agent: str = field(
        default_factory=lambda: _env("NEWS_USER_AGENT", "MarketPulseIndia/0.1 (learning project; RSS reader)")
    )


def get_stream_settings() -> StreamSettings:
    return StreamSettings()
