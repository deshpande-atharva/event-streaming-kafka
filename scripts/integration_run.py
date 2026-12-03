"""End-to-end integration run against the fake broker.

Produces the scripted demo lifecycle (6 valid events + 1 invalid
payload), drains the consumer, then exercises dedupe (crash-style
redelivery), DLQ listing, and a reset replay — printing the exact
counts. Used to produce the verified numbers in the README.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from event_streaming.broker import FakeBroker
from event_streaming.cli import _demo_events, cmd_produce_demo  # noqa: E402
from event_streaming.config import Settings  # noqa: E402
from event_streaming.consumer import OrderConsumer  # noqa: E402
from event_streaming.dlq import list_dlq  # noqa: E402
from event_streaming.replay import service_replay_requests  # noqa: E402
from event_streaming.store import Store  # noqa: E402


def main() -> None:
    settings = Settings(broker_mode="fake", sqlite_path=":memory:")
    broker = FakeBroker()
    store = Store(":memory:")
    consumer = OrderConsumer(broker, store, settings)
    consumer.start()

    # 6 valid events + 1 invalid raw payload.
    for event in _demo_events():
        broker.produce(settings.orders_topic, key=event.to_kafka_key(), value=event.to_kafka_value())
    import json
    from datetime import datetime, timezone
    from uuid import uuid4

    bad = json.dumps({
        "event_id": str(uuid4()), "event_type": "order_paid", "order_id": "ORD-1001",
        "customer_id": "CUST-42", "items": [], "total_cents": -5,
        "currency": "USD", "occurred_at": datetime.now(timezone.utc).isoformat(), "version": 1,
    }).encode()
    broker.produce(settings.orders_topic, key=b"ORD-1001", value=bad)

    produced = broker.end_offsets(settings.orders_topic)[0]
    outcomes = []
    while True:
        outcome = consumer.poll_once(timeout_s=0.05)
        if outcome is None:
            break
        outcomes.append(outcome.action)
    print(f"produced records: {produced}")
    print(f"consumed outcomes: {outcomes}")
    print(f"orders in read model: {len(store.list_orders())}")
    for order in store.list_orders():
        print(f"  {order.order_id}: status={order.status} events={order.event_count} total={order.total_cents}")
    print(f"processed events: {store.processed_count()}")
    print(f"DLQ messages: {len(list_dlq(broker, settings))}")
    print(f"DLQ reason: {list_dlq(broker, settings)[0].failure_reason[:80]}")

    # Crash-style redelivery: consume one new event WITHOUT committing
    # (as if the worker crashed between processing and commit), then
    # rewind to the committed offset and consume again.
    from event_streaming.events import EventType, OrderEvent, OrderItem

    crash_event = OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_CREATED, order_id="ORD-1003",
        customer_id="CUST-99",
        items=[OrderItem(sku="HD-010", quantity=1, unit_price_cents=8999)],
        total_cents=8999, occurred_at=datetime.now(timezone.utc),
    )
    broker.produce(settings.orders_topic, key=crash_event.to_kafka_key(), value=crash_event.to_kafka_value())
    raw = consumer._consumer.poll(0.5)
    assert raw is not None
    first = consumer.process_record(raw)
    assert first.action == "processed"
    assert store.processed_count() == 7
    consumer._consumer.reset_position_to_committed()  # crash: no commit happened
    redelivered = []
    while True:
        outcome = consumer.poll_once(timeout_s=0.05)
        if outcome is None:
            break
        redelivered.append(outcome.action)
    print(f"redelivered after simulated crash: {len(redelivered)} record(s), "
          f"outcomes: {redelivered}")
    print(f"processed events after redelivery: {store.processed_count()} "
          f"(ORD-1003 event count: {store.get_order('ORD-1003').event_count})")

    # Reset replay: rebuild the read model from the log.
    request_id = store.create_replay_request(reset_state=True)
    for _ in range(50):
        consumer.poll_once(timeout_s=0.05)
        service_replay_requests(broker, store, settings, consumer._consumer)
        if store.get_replay_request(request_id)["status"] == "completed":
            break
    print(f"replay request {request_id}: {store.get_replay_request(request_id)['status']}")
    print(f"orders after replay: {[(o.order_id, o.status, o.event_count) for o in store.list_orders()]}")
    print(f"processed events after replay: {store.processed_count()}")
    print(f"DLQ messages after replay: {len(list_dlq(broker, settings))}")
    consumer.stop()


if __name__ == "__main__":
    main()
