"""Schema validation: the Pydantic event model."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from event_streaming.events import EventType, OrderEvent, OrderItem


def _base(**overrides):  # type: ignore[no-untyped-def]
    payload = {
        "event_id": str(uuid4()),
        "event_type": "order_created",
        "order_id": "ORD-1001",
        "customer_id": "CUST-42",
        "items": [{"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999}],
        "total_cents": 12999,
        "currency": "USD",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "version": 1,
    }
    payload.update(overrides)
    return payload


def test_valid_created_event():
    event = OrderEvent.model_validate(_base())
    assert event.event_type == EventType.ORDER_CREATED
    assert event.total_cents == 12999


def test_total_must_match_line_items():
    with pytest.raises(ValidationError, match="does not match"):
        OrderEvent.model_validate(_base(total_cents=1))


def test_created_requires_items():
    with pytest.raises(ValidationError, match="at least one item"):
        OrderEvent.model_validate(_base(items=[], total_cents=0))


def test_negative_quantity_rejected():
    with pytest.raises(ValidationError):
        OrderEvent.model_validate(
            _base(items=[{"sku": "KB-001", "quantity": 0, "unit_price_cents": 100}])
        )


def test_negative_total_rejected():
    with pytest.raises(ValidationError):
        OrderEvent.model_validate(_base(total_cents=-5))


def test_unknown_event_type_rejected():
    with pytest.raises(ValidationError):
        OrderEvent.model_validate(_base(event_type="order_zapped"))


def test_non_usd_currency_rejected():
    with pytest.raises(ValidationError, match="only USD"):
        OrderEvent.model_validate(_base(currency="EUR"))


def test_unknown_fields_rejected():
    with pytest.raises(ValidationError):
        OrderEvent.model_validate(_base(surprise_field="nope"))


def test_bad_order_id_rejected():
    with pytest.raises(ValidationError):
        OrderEvent.model_validate(_base(order_id="ORD 1001!"))


def test_later_lifecycle_events_need_no_items():
    event = OrderEvent.model_validate(
        _base(event_type="order_paid", items=[], total_cents=12999)
    )
    assert event.items == []


def test_round_trip_through_kafka_bytes():
    event = OrderEvent.model_validate(_base())
    parsed = OrderEvent.from_kafka_value(event.to_kafka_value())
    assert parsed == event
    assert parsed.to_kafka_key() == b"ORD-1001"


def test_invalid_json_bytes_rejected():
    with pytest.raises((ValidationError, json.JSONDecodeError, ValueError)):
        OrderEvent.from_kafka_value(b"{not json")
