"""DLQ routing: invalid data is never dropped, and redrive works."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from event_streaming.dlq import list_dlq, redrive
from event_streaming.events import EventType, OrderEvent, OrderItem
from tests.conftest import drain


def _created(order_id: str = "ORD-1001") -> OrderEvent:
    return OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_CREATED, order_id=order_id,
        customer_id="CUST-42",
        items=[OrderItem(sku="KB-001", quantity=1, unit_price_cents=12999)],
        total_cents=12999, occurred_at=datetime.now(timezone.utc),
    )


def test_invalid_json_goes_to_dlq(broker, consumer, settings):
    broker.produce(settings.orders_topic, key=b"ORD-1001", value=b"{not json")
    outcomes = drain(consumer)
    assert [o.action for o in outcomes] == ["dlq_invalid"]
    messages = list_dlq(broker, settings)
    assert len(messages) == 1
    assert "schema validation failed" in messages[0].failure_reason
    assert messages[0].original_topic == settings.orders_topic
    assert messages[0].original_offset == 0


def test_total_mismatch_goes_to_dlq(broker, consumer, settings):
    bad = json.dumps({
        "event_id": str(uuid4()), "event_type": "order_created", "order_id": "ORD-1001",
        "customer_id": "CUST-42",
        "items": [{"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999}],
        "total_cents": 1, "currency": "USD",
        "occurred_at": datetime.now(timezone.utc).isoformat(), "version": 1,
    }).encode()
    broker.produce(settings.orders_topic, key=b"ORD-1001", value=bad)
    outcomes = drain(consumer)
    assert outcomes[0].action == "dlq_invalid"
    assert len(list_dlq(broker, settings)) == 1


def test_illegal_transition_goes_to_dlq(producer, consumer, settings, broker):
    ship = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_SHIPPED, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=12999, occurred_at=datetime.now(timezone.utc),
    )
    producer.publish(ship)  # no order exists yet
    outcomes = drain(consumer)
    assert outcomes[0].action == "dlq_transition"
    assert "unknown order" in outcomes[0].detail
    messages = list_dlq(broker, settings)
    assert len(messages) == 1
    assert "illegal transition" in messages[0].failure_reason


def test_redrive_after_fix_processes_successfully(producer, consumer, settings, broker, store):
    """Ship-before-pay lands in the DLQ; once created+paid exist, a
    redrive of the same event processes it and the order ships."""
    ship = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_SHIPPED, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=12999, occurred_at=datetime.now(timezone.utc),
    )
    producer.publish(ship)
    drain(consumer)
    assert len(list_dlq(broker, settings)) == 1

    producer.publish(_created())
    paid = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_PAID, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=12999, occurred_at=datetime.now(timezone.utc),
    )
    producer.publish(paid)
    drain(consumer)
    assert store.get_order("ORD-1001").status == "paid"

    result = redrive(broker, settings, partition=0, offset=0)
    assert result["redriven"] is True
    assert result["redrive_count"] == 1
    outcomes = drain(consumer)
    assert [o.action for o in outcomes] == ["processed"]
    assert store.get_order("ORD-1001").status == "shipped"


def test_redrive_of_still_invalid_message_returns_to_dlq(broker, consumer, settings):
    broker.produce(settings.orders_topic, key=b"ORD-1001", value=b"{not json")
    drain(consumer)
    assert len(list_dlq(broker, settings)) == 1
    redrive(broker, settings, partition=0, offset=0)
    outcomes = drain(consumer)
    assert outcomes[0].action == "dlq_invalid"
    messages = list_dlq(broker, settings)
    assert len(messages) == 2
    assert messages[1].redrive_count == 1


def test_redrive_cap_is_enforced(broker, consumer, settings):
    broker.produce(settings.orders_topic, key=b"ORD-1001", value=b"{not json")
    drain(consumer)
    # Each round redrives the *latest* DLQ record, whose redrive count
    # increments by one each time it fails validation again.
    for expected_count in range(1, settings.dlq_max_redrives + 1):
        latest = list_dlq(broker, settings)[-1]
        assert latest.redrive_count == expected_count - 1
        redrive(broker, settings, partition=0, offset=latest.offset)
        drain(consumer)
    latest = list_dlq(broker, settings)[-1]
    assert latest.redrive_count == settings.dlq_max_redrives
    with pytest.raises(RuntimeError, match="already redriven"):
        redrive(broker, settings, partition=0, offset=latest.offset)


def test_redrive_missing_offset_raises(broker, settings):
    import pytest

    with pytest.raises(ValueError, match="no DLQ record"):
        redrive(broker, settings, partition=0, offset=42)


def test_dlq_is_empty_initially(broker, settings):
    assert list_dlq(broker, settings) == []
