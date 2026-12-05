"""A small message-bus interface with a Kafka implementation and an in-memory one.

The producer and consumer only use ``Bus``. ``KafkaBus`` talks to a real broker with
confluent-kafka; ``MemoryBus`` imitates the parts of Kafka that matter for correctness
(keys, offsets, manual commits, redelivery of uncommitted messages) so the pipeline logic
is testable without a broker.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

log = logging.getLogger(__name__)


@dataclass
class Message:
    key: str
    value: bytes
    topic: str
    partition: int
    offset: int
    timestamp_ms: int


class Bus:
    def produce(self, key: str, value: bytes) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def flush(self) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def poll(self, max_messages: int, timeout: float) -> list[Message]:  # pragma: no cover
        raise NotImplementedError

    def commit(self, messages: list[Message]) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def lag(self) -> int | None:  # pragma: no cover - interface
        return None

    def close(self) -> None:
        pass


class MemoryBus(Bus):
    """One partition, one consumer group. Uncommitted messages are redelivered after ``restart``."""

    def __init__(self, topic: str = "news.raw"):
        self.topic = topic
        self.log: list[Message] = []
        self.position = 0  # next offset to hand out
        self.committed = 0  # next offset after the last committed message
        self.clock = lambda: int(time.time() * 1000)

    def produce(self, key: str, value: bytes) -> None:
        self.log.append(Message(key, value, self.topic, 0, len(self.log), self.clock()))

    def flush(self) -> None:
        pass

    def poll(self, max_messages: int, timeout: float) -> list[Message]:
        batch = self.log[self.position : self.position + max_messages]
        self.position += len(batch)
        return batch

    def commit(self, messages: list[Message]) -> None:
        if messages:
            self.committed = max(self.committed, max(m.offset for m in messages) + 1)

    def restart(self) -> None:
        """Simulate a consumer crash: it resumes from the last committed offset."""
        self.position = self.committed

    def lag(self) -> int:
        return len(self.log) - self.committed


class KafkaBus(Bus):
    def __init__(
        self, bootstrap_servers: str, topic: str, group_id: str | None = None, producer: bool = False
    ):
        from confluent_kafka import Consumer, Producer

        self.topic = topic
        self._producer = None
        self._consumer = None
        if producer:
            self._producer = Producer(
                {
                    "bootstrap.servers": bootstrap_servers,
                    "enable.idempotence": True,  # no duplicates from producer retries
                    "acks": "all",
                    "compression.type": "gzip",
                    "client.id": "marketpulse-news-producer",
                }
            )
        if group_id:
            self._consumer = Consumer(
                {
                    "bootstrap.servers": bootstrap_servers,
                    "group.id": group_id,
                    "enable.auto.commit": False,  # offsets are committed only after the warehouse write
                    "auto.offset.reset": "earliest",
                    "client.id": "marketpulse-sentiment-consumer",
                }
            )
            self._assigned = False
            self._consumer.subscribe([topic], on_assign=self._on_assign)

    # ------------------------------------------------------------ producing
    def produce(self, key: str, value: bytes) -> None:
        errors: list[str] = []

        def on_delivery(err, _msg):
            if err is not None:
                errors.append(str(err))

        self._producer.produce(self.topic, key=key.encode(), value=value, on_delivery=on_delivery)
        self._producer.poll(0)
        if errors:
            raise RuntimeError(f"Kafka delivery failed: {errors[0]}")

    def flush(self) -> None:
        remaining = self._producer.flush(30)
        if remaining:
            raise RuntimeError(f"{remaining} message(s) were not delivered to Kafka")

    # ------------------------------------------------------------ consuming
    def _on_assign(self, _consumer, _partitions) -> None:
        self._assigned = True

    def poll(self, max_messages: int, timeout: float) -> list[Message]:
        raw = []
        if not self._assigned:  # joining a group can take many seconds; do not mistake it for "no data"
            deadline = time.monotonic() + 60
            while not self._assigned and not raw and time.monotonic() < deadline:
                raw = self._consumer.consume(num_messages=max_messages, timeout=1.0)
        if not raw:
            raw = self._consumer.consume(num_messages=max_messages, timeout=timeout)
        out = []
        for m in raw:
            if m.error():
                log.warning("Kafka consumer error: %s", m.error())
                continue
            out.append(
                Message(
                    key=m.key().decode() if m.key() else "",
                    value=m.value(),
                    topic=m.topic(),
                    partition=m.partition(),
                    offset=m.offset(),
                    timestamp_ms=m.timestamp()[1],
                )
            )
        return out

    def commit(self, messages: list[Message]) -> None:
        from confluent_kafka import TopicPartition

        highest: dict[tuple[str, int], int] = {}
        for m in messages:
            k = (m.topic, m.partition)
            highest[k] = max(highest.get(k, -1), m.offset)
        offsets = [TopicPartition(t, p, o + 1) for (t, p), o in highest.items()]
        if offsets:
            self._consumer.commit(offsets=offsets, asynchronous=False)

    def lag(self) -> int | None:
        """Messages in the topic that this group has not committed yet."""
        from confluent_kafka import TopicPartition

        try:
            meta = self._consumer.list_topics(self.topic, timeout=10)
            total = 0
            for p in meta.topics[self.topic].partitions:
                tp = TopicPartition(self.topic, p)
                low, high = self._consumer.get_watermark_offsets(tp, timeout=10)
                committed = self._consumer.committed([tp], timeout=10)[0].offset
                total += high - (committed if committed >= 0 else low)
            return total
        except Exception as exc:  # lag is monitoring only; never stop the consumer for it
            log.warning("Could not read consumer lag: %s", exc)
            return None

    def close(self) -> None:
        if self._consumer is not None:
            self._consumer.close()


def ensure_topic(bootstrap_servers: str, topic: str) -> None:
    """Create the topic with log compaction (one message per article key), if it is missing."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    futures = admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=1,
                replication_factor=1,
                config={"cleanup.policy": "compact,delete", "retention.ms": str(14 * 24 * 3600 * 1000)},
            )
        ]
    )
    for _topic, future in futures.items():
        try:
            future.result()
            log.info("Created topic %s", topic)
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
