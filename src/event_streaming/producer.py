"""Producer: validate, then publish order events.

Validation happens *before* anything touches the broker, so a malformed
event is rejected by the caller (HTTP 422 from the API) instead of
being published. The broker-level guarantee comes from the
idempotent producer (``enable.idempotence=true``, ``acks=all`` in
:class:`~event_streaming.broker.RealBroker`): a retried publish
cannot create a duplicate record.
"""

from __future__ import annotations

from .broker import Broker, ProduceResult
from .config import Settings
from .events import OrderEvent


class OrderProducer:
    def __init__(self, broker: Broker, settings: Settings) -> None:
        self._broker = broker
        self._settings = settings

    def publish(self, event: OrderEvent) -> ProduceResult:
        """Publish one already-validated event. Returns broker metadata."""
        return self._broker.produce(
            self._settings.orders_topic,
            key=event.to_kafka_key(),
            value=event.to_kafka_value(),
            headers={"event-type": event.event_type.value, "event-id": str(event.event_id)},
        )

    def publish_raw(self, raw: bytes, key: bytes | None = None) -> ProduceResult:
        """Publish a raw payload without validation. Used by the DLQ
        redrive path, which republishes the original bytes verbatim."""
        return self._broker.produce(self._settings.orders_topic, key=key, value=raw)
