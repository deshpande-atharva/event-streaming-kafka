"""Dead-letter queue inspection and redrive.

Messages land on ``orders.dlq`` when they fail schema validation,
fail the state-transition check, or exhaust processing retries.
Nothing is ever silently dropped: every failure is a DLQ record
carrying the original payload plus ``x-*`` headers describing why
it failed and where it came from.

Redrive republishes the original payload to ``orders.events`` with
the same ``event_id``. The consumer's dedupe makes redrive safe:
if the event was already processed, the redelivery is skipped; if
it still fails validation it goes straight back to the DLQ. A
``x-redrive-count`` header caps redrives at ``dlq_max_redrives`` so
a permanently bad message cannot loop forever.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from .broker import Broker, Record
from .config import Settings


@dataclass
class DlqMessage:
    topic: str
    partition: int
    offset: int
    key: str | None
    payload: dict[str, Any] | str
    failure_reason: str
    original_topic: str
    original_offset: int | None
    redrive_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "topic": self.topic,
            "partition": self.partition,
            "offset": self.offset,
            "key": self.key,
            "payload": self.payload,
            "failure_reason": self.failure_reason,
            "original_topic": self.original_topic,
            "original_offset": self.original_offset,
            "redrive_count": self.redrive_count,
        }


def _record_to_dlq_message(record: Record) -> DlqMessage:
    try:
        payload: dict[str, Any] | str = json.loads(record.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        payload = record.value.decode("utf-8", errors="replace")
    original_offset = record.headers.get("x-original-offset")
    return DlqMessage(
        topic=record.topic,
        partition=record.partition,
        offset=record.offset,
        key=record.key.decode("utf-8", errors="replace") if record.key else None,
        payload=payload,
        failure_reason=record.headers.get("x-failure-reason", "unknown"),
        original_topic=record.headers.get("x-original-topic", record.topic),
        original_offset=int(original_offset) if original_offset else None,
        redrive_count=int(record.headers.get("x-redrive-count", "0")),
    )


def list_dlq(broker: Broker, settings: Settings, limit: int = 100) -> list[DlqMessage]:
    """Read DLQ messages from the beginning with a throwaway consumer
    group, so inspection never disturbs the main consumer group."""
    consumer = broker.create_consumer(
        f"dlq-inspector-{id(broker)}", [settings.dlq_topic], auto_offset_reset="earliest"
    )
    messages: list[DlqMessage] = []
    try:
        while len(messages) < limit:
            record = consumer.poll(0.5)
            if record is None:
                break
            messages.append(_record_to_dlq_message(record))
        return messages
    finally:
        consumer.close()


def redrive(
    broker: Broker, settings: Settings, partition: int, offset: int
) -> dict[str, Any]:
    """Republish one DLQ record to the main topic. Returns a status
    dict; raises ``ValueError`` for a missing record and
    ``RuntimeError`` when the redrive cap is hit."""
    record = broker.read_record(settings.dlq_topic, partition, offset)
    if record is None:
        raise ValueError(f"no DLQ record at partition {partition} offset {offset}")
    redrive_count = int(record.headers.get("x-redrive-count", "0"))
    if redrive_count >= settings.dlq_max_redrives:
        raise RuntimeError(
            f"DLQ record at offset {offset} already redriven "
            f"{redrive_count} time(s); max is {settings.dlq_max_redrives}"
        )
    headers = dict(record.headers)
    headers["x-redrive-count"] = str(redrive_count + 1)
    result = broker.produce(settings.orders_topic, key=record.key, value=record.value, headers=headers)
    return {
        "redriven": True,
        "from": {"topic": settings.dlq_topic, "partition": partition, "offset": offset},
        "to": {"topic": result.topic, "partition": result.partition, "offset": result.offset},
        "redrive_count": redrive_count + 1,
    }
