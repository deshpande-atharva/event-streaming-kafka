"""Event schema for the order pipeline.

The domain is an e-commerce order lifecycle. Every event is one of five
types describing a single order's progression. The schema is validated
with Pydantic on both produce and consume; anything that fails
validation is rejected to the dead-letter queue, never processed.

Event envelope (every event carries these fields):

- ``event_id``: UUID, globally unique; the idempotency key for consumers.
- ``event_type``: one of ``order_created`` | ``order_paid`` |
  ``order_shipped`` | ``order_cancelled`` | ``order_refunded``.
- ``order_id``: business key, e.g. ``"ORD-1001"``. Kafka message key.
- ``customer_id``: the customer the order belongs to.
- ``items``: line items; required and non-empty for ``order_created``,
  optional (default ``[]``) for later lifecycle events.
- ``total_cents``: order total in minor currency units. For
  ``order_created`` it must equal the sum of the line items exactly.
- ``currency``: ISO 4217 code; only ``USD`` is supported today.
- ``occurred_at``: when the business event happened (UTC).
- ``version``: schema version of this event, currently ``1``.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Annotated
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, model_validator


class EventType(StrEnum):
    ORDER_CREATED = "order_created"
    ORDER_PAID = "order_paid"
    ORDER_SHIPPED = "order_shipped"
    ORDER_CANCELLED = "order_cancelled"
    ORDER_REFUNDED = "order_refunded"


class OrderItem(BaseModel):
    """One line item on an order."""

    model_config = {"extra": "forbid"}

    sku: str = Field(min_length=1, max_length=64)
    quantity: Annotated[int, Field(gt=0, le=10_000)]
    unit_price_cents: Annotated[int, Field(ge=0, le=100_000_000)]


class OrderEvent(BaseModel):
    """A single order lifecycle event."""

    model_config = {"extra": "forbid"}

    event_id: UUID = Field(default_factory=uuid4)
    event_type: EventType
    order_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9][A-Za-z0-9\-_]*$")
    customer_id: str = Field(min_length=1, max_length=64)
    items: list[OrderItem] = Field(default_factory=list)
    total_cents: Annotated[int, Field(ge=0, le=100_000_000_000)]
    currency: str = Field(default="USD", pattern=r"^[A-Z]{3}$")
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    version: Annotated[int, Field(ge=1, le=1)] = 1

    @field_validator("currency")
    @classmethod
    def _only_usd_supported(cls, value: str) -> str:
        if value != "USD":
            raise ValueError("only USD is supported")
        return value

    @model_validator(mode="after")
    def _check_items_and_total(self) -> "OrderEvent":
        if self.event_type == EventType.ORDER_CREATED:
            if not self.items:
                raise ValueError("order_created requires at least one item")
            expected = sum(item.quantity * item.unit_price_cents for item in self.items)
            if self.total_cents != expected:
                raise ValueError(
                    f"total_cents {self.total_cents} does not match "
                    f"sum of line items {expected}"
                )
        return self

    def to_kafka_key(self) -> bytes:
        """Kafka message key: the order id, so all events for one order
        land on the same partition and stay ordered."""
        return self.order_id.encode("utf-8")

    def to_kafka_value(self) -> bytes:
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_kafka_value(cls, raw: bytes) -> "OrderEvent":
        """Parse and validate a raw Kafka record value."""
        return cls.model_validate_json(raw.decode("utf-8"))
