"""CLI: DLQ inspector and demo event producer.

Usage::

    # Inspect the dead-letter queue
    python -m event_streaming.cli dlq list [--limit 20]
    python -m event_streaming.cli dlq redrive --partition 0 --offset 3

    # Emit a scripted demo lifecycle (2 shipped orders, 1 cancelled,
    # 1 invalid event that lands in the DLQ)
    python -m event_streaming.cli produce-demo
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from uuid import uuid4

from .broker import make_broker
from .config import Settings
from .dlq import list_dlq, redrive
from .events import EventType, OrderEvent, OrderItem
from .producer import OrderProducer
from .store import Store


def _demo_events() -> list[OrderEvent]:
    now = datetime.now(timezone.utc)
    events: list[OrderEvent] = []
    # Order 1: full lifecycle created -> paid -> shipped.
    events.append(OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_CREATED, order_id="ORD-1001",
        customer_id="CUST-42",
        items=[OrderItem(sku="KB-001", quantity=1, unit_price_cents=12999),
               OrderItem(sku="MS-002", quantity=2, unit_price_cents=4999)],
        total_cents=22997, occurred_at=now))
    events.append(OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_PAID, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=22997, occurred_at=now))
    events.append(OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_SHIPPED, order_id="ORD-1001",
        customer_id="CUST-42", total_cents=22997, occurred_at=now))
    # Order 2: created -> paid -> cancelled.
    events.append(OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_CREATED, order_id="ORD-1002",
        customer_id="CUST-77",
        items=[OrderItem(sku="HD-010", quantity=1, unit_price_cents=8999)],
        total_cents=8999, occurred_at=now))
    events.append(OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_PAID, order_id="ORD-1002",
        customer_id="CUST-77", total_cents=8999, occurred_at=now))
    events.append(OrderEvent(
        event_id=uuid4(), event_type=EventType.ORDER_CANCELLED, order_id="ORD-1002",
        customer_id="CUST-77", total_cents=8999, occurred_at=now))
    return events


def cmd_produce_demo(settings: Settings) -> int:
    broker = make_broker(settings)
    producer = OrderProducer(broker, settings)
    for event in _demo_events():
        result = producer.publish(event)
        print(f"produced {event.event_type.value} order={event.order_id} "
              f"event_id={event.event_id} -> {result.topic}[{result.partition}]@{result.offset}")
    # One deliberately invalid payload, published raw: it will fail
    # consumer-side validation and land in the DLQ.
    bad = json.dumps({
        "event_id": str(uuid4()), "event_type": "order_paid", "order_id": "ORD-1001",
        "customer_id": "CUST-42", "items": [], "total_cents": -5,
        "currency": "USD", "occurred_at": datetime.now(timezone.utc).isoformat(), "version": 1,
    }).encode()
    result = broker.produce(settings.orders_topic, key=b"ORD-1001", value=bad)
    print(f"produced INVALID payload (total_cents=-5) -> {result.topic}[{result.partition}]@{result.offset}")
    print("7 records produced (6 valid events + 1 invalid payload).")
    broker.close()
    return 0


def cmd_dlq_list(settings: Settings, limit: int) -> int:
    broker = make_broker(settings)
    messages = list_dlq(broker, settings, limit=limit)
    if not messages:
        print("DLQ is empty.")
        return 0
    for m in messages:
        print(f"[{m.partition}@{m.offset}] key={m.key} redrives={m.redrive_count}")
        print(f"  reason: {m.failure_reason}")
        print(f"  payload: {json.dumps(m.payload)[:300]}")
    print(f"{len(messages)} DLQ message(s).")
    broker.close()
    return 0


def cmd_dlq_redrive(settings: Settings, partition: int, offset: int) -> int:
    broker = make_broker(settings)
    try:
        result = redrive(broker, settings, partition, offset)
    except (ValueError, RuntimeError) as exc:
        print(f"redrive failed: {exc}", file=sys.stderr)
        return 1
    print(f"redriven DLQ {partition}@{offset} -> "
          f"{result['to']['topic']}[{result['to']['partition']}]@{result['to']['offset']} "
          f"(redrive #{result['redrive_count']})")
    broker.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="event-streaming", description="Order event streaming CLI")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("produce-demo", help="publish a scripted demo lifecycle")
    dlq = sub.add_parser("dlq", help="dead-letter queue operations")
    dlq_sub = dlq.add_subparsers(dest="dlq_command", required=True)
    dlq_list = dlq_sub.add_parser("list", help="list DLQ messages")
    dlq_list.add_argument("--limit", type=int, default=20)
    dlq_redrive = dlq_sub.add_parser("redrive", help="redrive one DLQ message")
    dlq_redrive.add_argument("--partition", type=int, default=0)
    dlq_redrive.add_argument("--offset", type=int, required=True)
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    if args.command == "produce-demo":
        return cmd_produce_demo(settings)
    if args.command == "dlq" and args.dlq_command == "list":
        return cmd_dlq_list(settings, args.limit)
    if args.command == "dlq" and args.dlq_command == "redrive":
        return cmd_dlq_redrive(settings, args.partition, args.offset)
    parser.error("unknown command")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
