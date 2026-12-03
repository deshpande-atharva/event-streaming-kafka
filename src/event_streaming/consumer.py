"""Consumer: validate, dedupe, apply, commit — in that order.

Processing pipeline for each record on ``orders.events``:

1. **Parse + validate** with the Pydantic schema. Failure -> DLQ.
2. **Dedupe**: if ``event_id`` is already in ``processed_events``,
   skip the state update (the record is a redelivery) and commit.
3. **Transition check**: the event must be legal for the order's
   current status (see :mod:`event_streaming.store`). Illegal ->
   DLQ.
4. **Apply**: read-model update + idempotency insert in one SQLite
   transaction. A transient failure here is retried
   (``consumer_max_retries``); after the retries are exhausted the
   record goes to the DLQ.
5. **Commit** the Kafka offset, only after steps 1-4 succeeded.

Because the offset is committed after processing, a crash between
step 4 and step 5 causes a redelivery — but step 2 absorbs it, so
the read model is updated exactly once per event. That is
effectively-once processing; see README for the precise limits.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass

from pydantic import ValidationError

from .broker import Broker, Consumer, Record
from .config import Settings
from .events import OrderEvent
from .store import Store, validate_transition

logger = logging.getLogger(__name__)


@dataclass
class ProcessOutcome:
    """What happened to one record."""

    action: str  # processed | duplicate | dlq_invalid | dlq_transition | dlq_failed
    order_id: str | None = None
    detail: str = ""


class OrderConsumer:
    def __init__(self, broker: Broker, store: Store, settings: Settings) -> None:
        self._broker = broker
        self._store = store
        self._settings = settings
        self._consumer: Consumer | None = None
        self._stop_event = threading.Event()

    # -- lifecycle -------------------------------------------------------
    def start(self) -> Consumer:
        self._stop_event.clear()
        self._consumer = self._broker.create_consumer(
            self._settings.consumer_group, [self._settings.orders_topic]
        )
        return self._consumer

    def stop(self) -> None:
        self._stop_event.set()
        if self._consumer is not None:
            self._consumer.close()
            self._consumer = None

    # -- single-record processing ---------------------------------------
    def process_record(self, record: Record) -> ProcessOutcome:
        """Process one record end-to-end, including DLQ routing.
        Never raises for bad data; operational errors after retries
        are routed to the DLQ as well."""
        try:
            event = OrderEvent.from_kafka_value(record.value)
        except (ValidationError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            reason = f"schema validation failed: {exc}"
            self._send_to_dlq(record, reason)
            return ProcessOutcome(action="dlq_invalid", detail=reason)

        if self._store.is_processed(str(event.event_id)):
            return ProcessOutcome(action="duplicate", order_id=event.order_id)

        order = self._store.get_order(event.order_id)
        current_status = order.status if order else None
        transition_error = validate_transition(event, current_status)
        if transition_error is not None:
            self._send_to_dlq(record, f"illegal transition: {transition_error}")
            return ProcessOutcome(
                action="dlq_transition", order_id=event.order_id, detail=transition_error
            )

        last_error: Exception | None = None
        for attempt in range(1, self._settings.consumer_max_retries + 1):
            try:
                self._store.apply_event(event)
                return ProcessOutcome(action="processed", order_id=event.order_id)
            except Exception as exc:  # transient store failure: retry
                last_error = exc
                logger.warning("apply failed (attempt %d/%d): %s", attempt, self._settings.consumer_max_retries, exc)
                time.sleep(0.05 * attempt)
        reason = f"processing failed after {self._settings.consumer_max_retries} retries: {last_error}"
        self._send_to_dlq(record, reason)
        return ProcessOutcome(action="dlq_failed", order_id=event.order_id, detail=reason)

    def _send_to_dlq(self, record: Record, reason: str) -> None:
        redrives = int(record.headers.get("x-redrive-count", "0"))
        headers = {
            "x-original-topic": record.topic,
            "x-original-partition": str(record.partition),
            "x-original-offset": str(record.offset),
            "x-failure-reason": reason[:500],
            "x-redrive-count": str(redrives),
        }
        self._broker.produce(self._settings.dlq_topic, key=record.key, value=record.value, headers=headers)
        logger.info("routed record %s/%d to DLQ: %s", record.topic, record.offset, reason)

    # -- poll loop --------------------------------------------------------
    def poll_once(self, timeout_s: float = 1.0) -> ProcessOutcome | None:
        """Poll one record and process it, committing afterwards.
        Returns ``None`` when no record arrived or the consumer is stopped."""
        if self._consumer is None:
            if self._stop_event.is_set():
                return None
            self.start()
        assert self._consumer is not None
        record = self._consumer.poll(timeout_s)
        if record is None:
            return None
        outcome = self.process_record(record)
        self._consumer.commit(record)
        return outcome

    def run_forever(self, stop_after_idle_s: float | None = None) -> None:
        """Main worker loop. Also services replay requests from the
        control table (see :mod:`event_streaming.replay`)."""
        from .replay import service_replay_requests

        self.start()
        idle_since: float | None = None
        try:
            while not self._stop_event.is_set():
                outcome = self.poll_once(timeout_s=0.5)
                if self._stop_event.is_set():
                    break
                service_replay_requests(self._broker, self._store, self._settings, self._consumer)
                if outcome is None:
                    idle_since = time.monotonic() if idle_since is None else idle_since
                    if stop_after_idle_s is not None and time.monotonic() - idle_since > stop_after_idle_s:
                        return
                else:
                    idle_since = None
        finally:
            self.stop()
