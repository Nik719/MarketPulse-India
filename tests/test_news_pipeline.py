"""Pipeline 4 tests: URL keys, company matching, scoring, and the producer/consumer logic.

Everything runs on an in-memory bus. One extra test talks to a real Kafka broker when
KAFKA_TEST_BOOTSTRAP is set (for example ``localhost:9094``).
"""

import datetime as dt
import json
import os
import uuid
from pathlib import Path

import duckdb
import pytest

from streaming import news_producer as producer
from streaming import sentiment_consumer as consumer
from streaming.bus import MemoryBus
from streaming.matching import CompanyMatcher
from streaming.sentiment import LexiconScorer
from streaming.settings import StreamSettings
from streaming.urls import article_id, canonical_url

NEWS = Path(__file__).parent / "fixtures" / "news"


# ------------------------------------------------------------------ urls
def test_tracking_parameters_and_host_noise_are_removed():
    a = canonical_url("http://www.News.Example.com/markets/story-1/?utm_source=rss&from=mdr&id=7#top")
    b = canonical_url("https://news.example.com/markets/story-1?id=7&ref=twitter")
    assert a == b == "https://news.example.com/markets/story-1?id=7"
    assert article_id("https://news.example.com/x?utm_medium=a") == article_id("https://news.example.com/x/")


# ------------------------------------------------------------------ matching
@pytest.fixture(scope="module")
def matcher():
    return CompanyMatcher()


def found(matcher, text):
    return {m.symbol: m.confidence for m in matcher.match(text)}


def test_names_symbols_and_old_names(matcher):
    assert found(matcher, "Infosys shares surge; TCS also gains") == {"INFY": "high", "TCS": "high"}
    assert found(matcher, "Zomato gets a new name") == {"ETERNAL": "high"}  # old name -> current company
    assert found(matcher, "L&T wins order") == {"LT": "high"}


def test_longer_alias_masks_shorter_one(matcher):
    result = found(matcher, "HDFC Bank profit rises")
    assert result == {"HDFCBANK": "high"}  # not also HDFC


def test_ambiguous_words_are_low_confidence(matcher):
    assert found(matcher, "BSE shares fall") == {"BSE": "low"}
    assert found(matcher, "Eternal moments for markets") == {"ETERNAL": "low"}


def test_no_match_in_unrelated_headline(matcher):
    assert found(matcher, "Sensex ends flat as investors await RBI policy") == {}


def test_one_mention_per_company_best_confidence_wins(matcher):
    (m,) = matcher.match("Eternal Ltd rallies as Eternal grows")
    assert m.confidence == "high" and m.matched_alias == "Eternal Ltd"


# ------------------------------------------------------------------ sentiment
@pytest.mark.parametrize(
    "title,label",
    [
        ("Stock surges after strong results and upgrade", "positive"),
        ("Shares plunge as company warns of weak demand", "negative"),
        ("Sensex ends flat as investors await policy", "neutral"),
        ("Company fails to beat estimates", "negative"),  # negation flips "beat"
        ("Shares hit record low", "negative"),
        ("Shares hit record high", "positive"),
    ],
)
def test_lexicon_labels(title, label):
    assert LexiconScorer().score(title).label == label


def test_score_stays_in_range():
    s = LexiconScorer().score("surge " * 50 + "gain jump rally")
    assert -1 < s.score < 1


# ------------------------------------------------------------------ producer
def _settings(tmp_path, **kw) -> StreamSettings:
    return StreamSettings(state_dir=tmp_path / "state", batch_size=3, batch_seconds=0.01, **kw)


def _publish_fixtures(bus, settings):
    return sum(
        producer.publish_file(bus, NEWS / f"{name}.xml", name, settings)
        for name in ("sample_feed_markets", "sample_feed_business")
    )


def test_duplicate_stories_across_feeds_are_published_once(tmp_path):
    bus, settings = MemoryBus(), _settings(tmp_path)
    sent = _publish_fixtures(bus, settings)
    keys = [m.key for m in bus.log]
    assert sent == 9 and len(keys) == len(set(keys))  # 7 + 3 items, 1 shared story, 1 untitled dropped
    assert _publish_fixtures(bus, settings) == 0  # a second poll sends nothing


def test_events_carry_timestamp_and_source(tmp_path):
    bus, settings = MemoryBus(), _settings(tmp_path)
    _publish_fixtures(bus, settings)
    for m in bus.log:
        body = json.loads(m.value)
        assert body["source"] and body["published_at"] and body["article_id"]
        assert m.key == body["url"]
    undated = [json.loads(m.value) for m in bus.log if "wipro" in m.key][0]
    assert undated["published_at_estimated"] is True


# ------------------------------------------------------------------ consumer
def _rows(env, sql):
    con = duckdb.connect(str(env / "test.duckdb"), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_consumer_loads_events_and_mentions(local_env, tmp_path):
    bus, settings = MemoryBus(), _settings(tmp_path)
    _publish_fixtures(bus, settings)
    summary = consumer.run_consumer(bus, settings, once=True)
    assert summary["messages"] == 9 and summary["loaded"] == 9 and summary["batches"] == 3
    assert bus.lag() == 0
    assert _rows(
        local_env, "select count(*), count(distinct article_id), count(distinct url) from raw.news_events"
    ) == [(9, 9, 9)]
    infosys = _rows(
        local_env,
        "select m.symbol, m.confidence, e.sentiment_label from raw.news_company_mentions m "
        "join raw.news_events e using (article_id) where e.title like 'Infosys%' order by 1",
    )
    assert infosys == [("INFY", "high", "positive"), ("TCS", "high", "positive")]


def test_crash_before_commit_redelivers_without_duplicates(local_env, tmp_path, monkeypatch):
    bus, settings = MemoryBus(), _settings(tmp_path)
    _publish_fixtures(bus, settings)

    real_commit = bus.commit
    calls = {"n": 0}

    def flaky_commit(messages):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("consumer crashed after writing, before committing")
        real_commit(messages)

    monkeypatch.setattr(bus, "commit", flaky_commit)
    with pytest.raises(RuntimeError):
        consumer.run_consumer(bus, settings, once=True)
    assert bus.lag() > 0  # the second batch was written but not committed

    bus.restart()
    monkeypatch.setattr(bus, "commit", real_commit)
    consumer.run_consumer(bus, settings, once=True)  # redelivers the uncommitted batch
    assert bus.lag() == 0
    assert _rows(local_env, "select count(*), count(distinct article_id) from raw.news_events") == [(9, 9)]
    assert _rows(
        local_env, "select count(*) - count(distinct mention_id) from raw.news_company_mentions"
    ) == [(0,)]


def test_bad_message_goes_to_dead_letter_and_stream_continues(local_env, tmp_path):
    bus, settings = MemoryBus(), _settings(tmp_path)
    bus.produce("bad", b"not json")
    bus.produce("incomplete", json.dumps({"article_id": "x", "url": "u"}).encode())
    producer.publish_file(bus, NEWS / "sample_feed_business.xml", "biz", settings)
    summary = consumer.run_consumer(bus, settings, once=True)
    assert summary["dead_letters"] == 2 and summary["loaded"] == 3
    assert bus.lag() == 0
    lines = (settings.state_dir / "news_dead_letter.jsonl").read_text().splitlines()
    assert len(lines) == 2


def test_redelivered_key_replaces_mentions(local_env, tmp_path):
    bus, settings = MemoryBus(), _settings(tmp_path)
    event = {
        "article_id": "a1", "url": "https://x.example/a1", "title": "Infosys gains", "summary": "",
        "source": "t", "published_at": dt.datetime(2024, 12, 2, tzinfo=dt.UTC).isoformat(),
        "produced_at": dt.datetime.now(dt.UTC).isoformat(),
    }  # fmt: skip
    bus.produce("k", json.dumps(event).encode())
    event["title"] = "TCS gains"  # same key, corrected headline
    bus.produce("k", json.dumps(event).encode())
    consumer.run_consumer(bus, settings, once=True)
    assert _rows(local_env, "select symbol from raw.news_company_mentions") == [("TCS",)]


# ------------------------------------------------------------------ real broker (optional)
@pytest.mark.skipif(
    not os.getenv("KAFKA_TEST_BOOTSTRAP"), reason="set KAFKA_TEST_BOOTSTRAP to run against a broker"
)
def test_end_to_end_against_a_real_kafka_broker(local_env, tmp_path):
    from streaming.bus import KafkaBus, ensure_topic

    servers = os.environ["KAFKA_TEST_BOOTSTRAP"]
    topic = f"news.test.{uuid.uuid4().hex[:8]}"
    settings = StreamSettings(
        bootstrap_servers=servers, topic=topic, group_id=f"g-{topic}", state_dir=tmp_path / "state",
        batch_size=4, batch_seconds=2.0,
    )  # fmt: skip
    ensure_topic(servers, topic)
    prod = KafkaBus(servers, topic, producer=True)
    assert _publish_fixtures(prod, settings) == 9

    cons = KafkaBus(servers, topic, group_id=settings.group_id)
    try:
        first = consumer.run_consumer(cons, settings, once=True)
        assert first["loaded"] == 9 and cons.lag() == 0
    finally:
        cons.close()

    # a new consumer in the same group resumes from the committed offsets: nothing to do
    again = KafkaBus(servers, topic, group_id=settings.group_id)
    try:
        assert consumer.run_consumer(again, settings, once=True)["messages"] == 0
    finally:
        again.close()
    assert _rows(local_env, "select count(*), count(distinct article_id) from raw.news_events") == [(9, 9)]
