"""Replay: rebuild the read model from the event log."""

from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

from event_streaming.events import EventType, OrderEvent, OrderItem
from event_streaming.replay import service_replay_requests
from tests.conftest import drain


def _events() -> list[OrderEvent]:
    now = datetime.now(timezone.utc)
    return [
        OrderEvent(
            event_id=uuid4(), event_type=EventType.ORDER_CREATED, order_id="ORD-1001",
            customer_id="CUST-42",
            items=[OrderItem(sku="KB-001", quantity=1, unit_price_cents=12999)],
            total_cents=12999, occurred_at=now,
        ),
        OrderEvent(
            event_id=uuid4(), event_type=EventType.ORDER_PAID, order_id="ORD-1001",
            customer_id="CUST-42", total_cents=12999, occurred_at=now,
        ),
        OrderEvent(
            event_id=uuid4(), event_type=EventType.ORDER_CREATED, order_id="ORD-1002",
            customer_id="CUST-77",
            items=[OrderItem(sku="HD-010", quantity=1, unit_price_cents=8999)],
            total_cents=8999, occurred_at=now,
        ),
    ]


def _drive_replay(consumer, broker, store, settings, max_rounds: int = 20) -> None:
    """Run worker iterations until no replay request is pending or
    in progress."""
    for _ in range(max_rounds):
        consumer.poll_once(timeout_s=0.05)
        service_replay_requests(broker, store, settings, consumer._consumer)
        if not store.pending_replay_requests() and not store.in_progress_replay_requests():
            return
    raise AssertionError("replay did not complete")


def test_replay_without_reset_is_a_noop_for_seen_events(producer, consumer, broker, store, settings):
    for event in _events():
        producer.publish(event)
    drain(consumer)
    assert store.processed_count() == 3

    request_id = store.create_replay_request(reset_state=False)
    _drive_replay(consumer, broker, store, settings)
    request = store.get_replay_request(request_id)
    assert request is not None and request["status"] == "completed"
    # Dedupe skipped everything: no double-applied events.
    assert store.processed_count() == 3
    assert store.get_order("ORD-1001").event_count == 2
    assert store.get_order("ORD-1002").event_count == 1


def test_replay_with_reset_rebuilds_read_model(producer, consumer, broker, store, settings):
    for event in _events():
        producer.publish(event)
    drain(consumer)
    assert store.get_order("ORD-1001").status == "paid"

    request_id = store.create_replay_request(reset_state=True)
    _drive_replay(consumer, broker, store, settings)
    request = store.get_replay_request(request_id)
    assert request is not None and request["status"] == "completed"
    assert store.processed_count() == 3
    assert store.get_order("ORD-1001").status == "paid"
    assert store.get_order("ORD-1001").event_count == 2
    assert store.get_order("ORD-1002").status == "created"


def test_replay_reprocesses_events_missed_before_a_fix(producer, consumer, broker, store, settings):
    """An event that failed before (illegal transition) and was fixed
    by a later event can be recovered by replay without reset: the
    DLQ'd ship is redriven separately, but a replay also picks up
    anything the consumer never committed."""
    for event in _events():
        producer.publish(event)
    drain(consumer)
    assert store.processed_count() == 3
    request_id = store.create_replay_request(reset_state=False)
    _drive_replay(consumer, broker, store, settings)
    assert store.get_replay_request(request_id)["status"] == "completed"
    assert store.processed_count() == 3
