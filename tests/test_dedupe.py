"""Dedupe / idempotent consumption: redelivery never double-applies."""

from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

from event_streaming.events import EventType, OrderEvent, OrderItem
from tests.conftest import drain


def _created(order_id: str = "ORD-1001") -> OrderEvent:
    return OrderEvent(
        event_id=uuid4(),
        event_type=EventType.ORDER_CREATED,
        order_id=order_id,
        customer_id="CUST-42",
        items=[OrderItem(sku="KB-001", quantity=1, unit_price_cents=12999)],
        total_cents=12999,
        occurred_at=datetime.now(timezone.utc),
    )


def test_happy_path_lifecycle_builds_read_model(producer, consumer, store):
    paid = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_PAID, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=12999,
        occurred_at=datetime.now(timezone.utc),
    )
    shipped = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_SHIPPED, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=12999,
        occurred_at=datetime.now(timezone.utc),
    )
    for event in (_created(), paid, shipped):
        producer.publish(event)
    outcomes = drain(consumer)
    assert [o.action for o in outcomes] == ["processed"] * 3
    order = store.get_order("ORD-1001")
    assert order is not None
    assert order.status == "shipped"
    assert order.event_count == 3
    assert order.total_cents == 12999
    assert store.processed_count() == 3


def test_redelivery_after_crash_is_deduped(producer, consumer, store, broker):
    """Produce once, consume without committing (crash), consume again:
    the event is applied exactly once."""
    event = _created()
    producer.publish(event)
    record = consumer._consumer.poll(0.5)
    assert record is not None
    outcome = consumer.process_record(record)
    assert outcome.action == "processed"
    assert store.get_order("ORD-1001").event_count == 1
    # Crash: never committed, so the broker redelivers.
    consumer._consumer.reset_position_to_committed()
    record2 = consumer._consumer.poll(0.5)
    assert record2 is not None and record2.offset == record.offset
    outcome2 = consumer.process_record(record2)
    assert outcome2.action == "duplicate"
    assert store.get_order("ORD-1001").event_count == 1
    assert store.processed_count() == 1


def test_duplicate_event_id_from_producer_is_skipped(producer, consumer, store):
    event = _created()
    producer.publish(event)
    producer.publish(event)  # same event_id published twice
    outcomes = drain(consumer)
    assert [o.action for o in outcomes] == ["processed", "duplicate"]
    assert store.get_order("ORD-1001").event_count == 1


def test_cancelled_after_created(producer, consumer, store):
    cancelled = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_CANCELLED, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=12999,
        occurred_at=datetime.now(timezone.utc),
    )
    producer.publish(_created())
    producer.publish(cancelled)
    drain(consumer)
    assert store.get_order("ORD-1001").status == "cancelled"


def test_paid_with_wrong_total_is_rejected(producer, consumer, store):
    wrong_paid = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_PAID, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=1,
        occurred_at=datetime.now(timezone.utc),
    )
    producer.publish(_created())
    producer.publish(wrong_paid)
    outcomes = drain(consumer)
    assert [o.action for o in outcomes] == ["processed", "dlq_failed"]
    assert store.get_order("ORD-1001").status == "created"
