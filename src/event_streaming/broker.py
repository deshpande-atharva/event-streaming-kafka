"""Broker abstraction: one interface, two implementations.

- :class:`FakeBroker` — in-memory, deterministic, used by the test
  suite, the local demo, and the FastAPI service when
  ``EVENT_STREAMING_BROKER=fake``. It models topics as append-only
  logs with per-partition offsets and per-group committed offsets,
  so dedupe, DLQ routing, and replay behave the same as against a
  real broker.
- :class:`RealBroker` — thin adapter over ``confluent-kafka``
  (librdkafka). The producer is idempotent (``enable.idempotence``)
  with ``acks=all``; the consumer commits offsets manually, only
  after successful processing.

Both expose the same :class:`Broker` protocol so producers, consumers,
the DLQ inspector, and the API never know which one they use.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

from .config import Settings


@dataclass
class Record:
    """A single Kafka record, as seen by a consumer."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    headers: dict[str, str] = field(default_factory=dict)
    timestamp_ms: int = 0


@dataclass
class ProduceResult:
    topic: str
    partition: int
    offset: int


class Consumer(Protocol):
    def poll(self, timeout_s: float) -> Record | None: ...
    def commit(self, record: Record) -> None: ...
    def seek_to_beginning(self) -> None: ...
    def reset_to_beginning(self) -> None: ...
    def committed_offsets(self) -> dict[tuple[str, int], int]: ...
    def close(self) -> None: ...


class Broker(Protocol):
    def produce(
        self, topic: str, key: bytes | None, value: bytes, headers: dict[str, str] | None = None
    ) -> ProduceResult: ...
    def create_consumer(
        self, group_id: str, topics: list[str], auto_offset_reset: str = "earliest"
    ) -> Consumer: ...
    def end_offsets(self, topic: str) -> dict[int, int]: ...
    def group_offsets(self, group_id: str, topic: str) -> dict[int, int]: ...
    def read_record(self, topic: str, partition: int, offset: int) -> Record | None: ...
    def close(self) -> None: ...


# ---------------------------------------------------------------------------
# Fake (in-memory) broker
# ---------------------------------------------------------------------------


class FakeConsumer:
    """A consumer over the fake broker.

    Position is tracked per consumer instance (``_position``); the
    committed offset is stored on the broker per consumer group and
    only moves on :meth:`commit`. ``reset_position_to_committed``
    simulates a crash before commit: the next poll redelivers
    everything since the last commit.
    """

    def __init__(self, broker: "FakeBroker", group_id: str, topics: list[str]) -> None:
        self._broker = broker
        self._group_id = group_id
        self._topics = topics
        self._position: dict[tuple[str, int], int] = {}
        self._closed = False

    def poll(self, timeout_s: float) -> Record | None:
        deadline = time.monotonic() + timeout_s
        while True:
            with self._broker._lock:
                for topic in self._topics:
                    for partition in sorted(self._broker._logs[topic]):
                        pos = self._position.get((topic, partition), 0)
                        log = self._broker._logs[topic][partition]
                        if pos < len(log):
                            record = log[pos]
                            self._position[(topic, partition)] = pos + 1
                            return record
            if time.monotonic() >= deadline:
                return None
            time.sleep(0.005)

    def commit(self, record: Record) -> None:
        with self._broker._lock:
            key = (self._group_id, record.topic, record.partition)
            self._broker._committed[key] = max(
                self._broker._committed.get(key, 0), record.offset + 1
            )

    def seek_to_beginning(self) -> None:
        with self._broker._lock:
            for topic in self._topics:
                for partition in self._broker._logs[topic]:
                    self._position[(topic, partition)] = 0

    def reset_to_beginning(self) -> None:
        """Replay reset: rewind the read position AND the group's
        committed offsets to 0, so reprocessing re-commits from the
        start and replay completion can be tracked."""
        with self._broker._lock:
            for topic in self._topics:
                for partition in self._broker._logs[topic]:
                    self._position[(topic, partition)] = 0
                    self._broker._committed[(self._group_id, topic, partition)] = 0

    def reset_position_to_committed(self) -> None:
        """Simulate a crash before commit: rewind to committed offsets."""
        with self._broker._lock:
            for topic in self._topics:
                for partition in self._broker._logs[topic]:
                    committed = self._broker._committed.get(
                        (self._group_id, topic, partition), 0
                    )
                    self._position[(topic, partition)] = committed

    def committed_offsets(self) -> dict[tuple[str, int], int]:
        with self._broker._lock:
            return {
                (topic, partition): self._broker._committed.get(
                    (self._group_id, topic, partition), 0
                )
                for topic in self._topics
                for partition in self._broker._logs[topic]
            }

    def close(self) -> None:
        self._closed = True


class FakeBroker:
    """Deterministic in-memory Kafka stand-in.

    Single partition (partition 0) per topic. Offsets are 0-based and
    dense. Thread-safe so the API and a worker thread can share it.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._logs: dict[str, dict[int, list[Record]]] = {}
        self._committed: dict[tuple[str, str, int], int] = {}

    def _ensure_topic(self, topic: str) -> None:
        self._logs.setdefault(topic, {0: []})

    def produce(
        self, topic: str, key: bytes | None, value: bytes, headers: dict[str, str] | None = None
    ) -> ProduceResult:
        with self._lock:
            self._ensure_topic(topic)
            log = self._logs[topic][0]
            offset = len(log)
            record = Record(
                topic=topic,
                partition=0,
                offset=offset,
                key=key,
                value=value,
                headers=dict(headers or {}),
                timestamp_ms=int(time.time() * 1000),
            )
            log.append(record)
            return ProduceResult(topic=topic, partition=0, offset=offset)

    def create_consumer(
        self, group_id: str, topics: list[str], auto_offset_reset: str = "earliest"
    ) -> FakeConsumer:
        with self._lock:
            for topic in topics:
                self._ensure_topic(topic)
        consumer = FakeConsumer(self, group_id, topics)
        if auto_offset_reset == "earliest":
            consumer.seek_to_beginning()
        else:  # "latest": start at the end of each log
            with self._lock:
                for topic in topics:
                    for partition, log in self._logs[topic].items():
                        consumer._position[(topic, partition)] = len(log)
        return consumer

    def end_offsets(self, topic: str) -> dict[int, int]:
        with self._lock:
            self._ensure_topic(topic)
            return {p: len(log) for p, log in self._logs[topic].items()}

    def group_offsets(self, group_id: str, topic: str) -> dict[int, int]:
        with self._lock:
            self._ensure_topic(topic)
            return {
                p: self._committed.get((group_id, topic, p), 0)
                for p in self._logs[topic]
            }

    def read_record(self, topic: str, partition: int, offset: int) -> Record | None:
        with self._lock:
            log = self._logs.get(topic, {}).get(partition, [])
            if 0 <= offset < len(log):
                return log[offset]
            return None

    def close(self) -> None:
        pass


# ---------------------------------------------------------------------------
# Real broker (confluent-kafka / librdkafka)
# ---------------------------------------------------------------------------


class RealConsumer:
    """Manual-commit consumer over confluent-kafka."""

    def __init__(self, settings: Settings, group_id: str, topics: list[str]) -> None:
        from confluent_kafka import Consumer as _CKConsumer

        self._consumer = _CKConsumer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "group.id": group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "enable.partition.eof": False,
            }
        )
        self._consumer.subscribe(topics)
        self._topics = topics

    def poll(self, timeout_s: float) -> Record | None:
        msg = self._consumer.poll(timeout_s)
        if msg is None:
            return None
        if msg.error():
            raise RuntimeError(f"consumer error: {msg.error()}")
        headers = {k: (v.decode("utf-8") if isinstance(v, bytes) else str(v)) for k, v in (msg.headers() or [])}
        return Record(
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
            key=msg.key(),
            value=msg.value() or b"",
            headers=headers,
            timestamp_ms=msg.timestamp()[1],
        )

    def commit(self, record: Record) -> None:
        from confluent_kafka import Message, TopicPartition

        # Commit the offset *after* the processed record.
        self._consumer.commit(
            offsets=[TopicPartition(record.topic, record.partition, record.offset + 1)],
            asynchronous=False,
        )

    def seek_to_beginning(self) -> None:
        from confluent_kafka import OFFSET_BEGINNING, TopicPartition

        assignment = self._consumer.assignment()
        if not assignment:
            # Trigger assignment with a zero-timeout poll, then retry.
            self._consumer.poll(0)
            assignment = self._consumer.assignment()
        for tp in assignment:
            self._consumer.seek(TopicPartition(tp.topic, tp.partition, OFFSET_BEGINNING))

    def reset_to_beginning(self) -> None:
        """Replay reset: seek to the beginning AND commit offset 0 for
        every assigned partition, so the group's stored offsets rewind
        and replay completion can be tracked against them."""
        from confluent_kafka import OFFSET_BEGINNING, TopicPartition

        self.seek_to_beginning()
        assignment = self._consumer.assignment()
        if assignment:
            self._consumer.commit(
                offsets=[
                    TopicPartition(tp.topic, tp.partition, 0) for tp in assignment
                ],
                asynchronous=False,
            )

    def committed_offsets(self) -> dict[tuple[str, int], int]:
        from confluent_kafka import TopicPartition

        assignment = self._consumer.assignment()
        committed = self._consumer.committed(
            [TopicPartition(tp.topic, tp.partition) for tp in assignment]
        )
        return {(tp.topic, tp.partition): tp.offset for tp in committed}

    def close(self) -> None:
        self._consumer.close()


class RealBroker:
    """Adapter over confluent-kafka.

    Producer: idempotent (``enable.idempotence=true``) with
    ``acks=all``. librdkafka then guarantees no duplicate writes
    from producer retries within a session, and that a record is
    only acknowledged once all in-sync replicas have it.
    """

    def __init__(self, settings: Settings) -> None:
        from confluent_kafka import Producer as _CKProducer

        self._settings = settings
        self._producer = _CKProducer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "enable.idempotence": True,
                "acks": "all",
            }
        )

    def produce(
        self, topic: str, key: bytes | None, value: bytes, headers: dict[str, str] | None = None
    ) -> ProduceResult:
        error: list[Exception] = []
        metadata: list[tuple[int, int]] = []

        def _delivery(err: Any, msg: Any) -> None:
            if err is not None:
                error.append(RuntimeError(str(err)))
            else:
                metadata.append((msg.partition(), msg.offset()))

        self._producer.produce(
            topic,
            key=key,
            value=value,
            headers=[(k, v.encode("utf-8")) for k, v in (headers or {}).items()],
            on_delivery=_delivery,
        )
        remaining = self._producer.flush(30)
        if remaining:
            raise RuntimeError(f"producer flush timed out with {remaining} message(s) undelivered")
        if error:
            raise error[0]
        partition, offset = metadata[0]
        return ProduceResult(topic=topic, partition=partition, offset=offset)

    def create_consumer(
        self, group_id: str, topics: list[str], auto_offset_reset: str = "earliest"
    ) -> RealConsumer:
        return RealConsumer(self._settings, group_id, topics)

    def end_offsets(self, topic: str) -> dict[int, int]:
        from confluent_kafka import TopicPartition

        consumer = self._make_admin_consumer()
        try:
            metadata = consumer.list_topics(topic, timeout=10)
            partitions = list(metadata.topics[topic].partitions.keys())
            tps = [TopicPartition(topic, p) for p in partitions]
            watermarks = {
                tp.partition: consumer.get_watermark_offsets(tp, timeout=10)[1] for tp in tps
            }
            return watermarks
        finally:
            consumer.close()

    def group_offsets(self, group_id: str, topic: str) -> dict[int, int]:
        from confluent_kafka.admin import AdminClient, ConsumerGroupTopicPartitions
        from confluent_kafka import TopicPartition

        admin = AdminClient({"bootstrap.servers": self._settings.bootstrap_servers})
        metadata = admin.list_topics(topic, timeout=10)
        partitions = list(metadata.topics[topic].partitions.keys())
        request = [
            ConsumerGroupTopicPartitions(
                group_id, [TopicPartition(topic, p) for p in partitions]
            )
        ]
        futures = admin.list_consumer_group_offsets(request, request_timeout=10)
        result = futures[group_id].result()
        return {tp.partition: tp.offset for tp in result.topic_partitions}

    def read_record(self, topic: str, partition: int, offset: int) -> Record | None:
        from confluent_kafka import Consumer as _CKConsumer
        from confluent_kafka import TopicPartition

        consumer = _CKConsumer(
            {
                "bootstrap.servers": self._settings.bootstrap_servers,
                "group.id": f"dlq-inspector-{topic}-{partition}-{offset}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        try:
            consumer.assign([TopicPartition(topic, partition, offset)])
            msg = consumer.poll(10)
            if msg is None or msg.error():
                return None
            headers = {k: (v.decode("utf-8") if isinstance(v, bytes) else str(v)) for k, v in (msg.headers() or [])}
            return Record(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                key=msg.key(),
                value=msg.value() or b"",
                headers=headers,
                timestamp_ms=msg.timestamp()[1],
            )
        finally:
            consumer.close()

    def _make_admin_consumer(self):  # type: ignore[no-untyped-def]
        from confluent_kafka import Consumer as _CKConsumer

        return _CKConsumer(
            {
                "bootstrap.servers": self._settings.bootstrap_servers,
                "group.id": "admin-probe",
                "enable.auto.commit": False,
            }
        )

    def close(self) -> None:
        self._producer.flush(10)


def make_broker(settings: Settings) -> Broker:
    """Build the broker selected by ``EVENT_STREAMING_BROKER``."""
    if settings.broker_mode == "fake":
        return FakeBroker()
    return RealBroker(settings)
