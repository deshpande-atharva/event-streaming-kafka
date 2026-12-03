"""FastAPI service tests against the fake broker (in-process worker)."""

from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from event_streaming.api import create_app
from event_streaming.config import Settings


@pytest.fixture
def client():
    settings = Settings(broker_mode="fake", sqlite_path=":memory:")
    app = create_app(settings)
    with TestClient(app) as c:
        yield c


def _wait_for_status(client: TestClient, order_id: str, status: str | None = None,
                     timeout_s: float = 5.0) -> dict:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        resp = client.get(f"/orders/{order_id}")
        if resp.status_code == 200 and (status is None or resp.json()["status"] == status):
            return resp.json()
        time.sleep(0.05)
    raise AssertionError(f"order {order_id} never reached status {status or 'any'}")


def _wait_for_lag_zero(client: TestClient, group_id: str = "order-processor", timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        resp = client.get(f"/consumer-groups/{group_id}/status")
        parts = resp.json()["partitions"]
        if parts and all(p["lag"] == 0 for p in parts):
            return
        time.sleep(0.05)
    raise AssertionError("consumer lag never reached zero")


def test_health(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["broker_mode"] == "fake"


def test_publish_then_read_model(client):
    event = {
        "event_type": "order_created", "order_id": "ORD-1001", "customer_id": "CUST-42",
        "items": [{"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999}],
        "total_cents": 12999, "currency": "USD", "version": 1,
    }
    resp = client.post("/events", json=event)
    assert resp.status_code == 202
    body = resp.json()
    assert body["order_id"] == "ORD-1001"
    assert body["topic"] == "orders.events"
    assert body["offset"] == 0

    order = _wait_for_status(client, "ORD-1001")
    assert order["status"] == "created"
    assert order["event_count"] == 1

    resp = client.get("/orders")
    assert [o["order_id"] for o in resp.json()] == ["ORD-1001"]


def test_publish_invalid_event_is_422_and_never_published(client):
    event = {
        "event_type": "order_created", "order_id": "ORD-1001", "customer_id": "CUST-42",
        "items": [{"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999}],
        "total_cents": 1, "currency": "USD", "version": 1,
    }
    resp = client.post("/events", json=event)
    assert resp.status_code == 422
    assert client.get("/orders").json() == []


def test_unknown_order_is_404(client):
    assert client.get("/orders/ORD-9999").status_code == 404


def test_consumer_group_status_shows_lag_draining(client):
    client.post("/events", json={
        "event_type": "order_created", "order_id": "ORD-1001", "customer_id": "CUST-42",
        "items": [{"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999}],
        "total_cents": 12999, "currency": "USD", "version": 1,
    })
    _wait_for_lag_zero(client)
    resp = client.get("/consumer-groups/order-processor/status")
    assert resp.status_code == 200
    part = resp.json()["partitions"][0]
    assert part["committed_offset"] == 1
    assert part["end_offset"] == 1
    assert part["lag"] == 0


def test_full_lifecycle_through_api(client):
    base = {"order_id": "ORD-1001", "customer_id": "CUST-42", "currency": "USD", "version": 1}
    client.post("/events", json={**base, "event_type": "order_created",
                                 "items": [{"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999}],
                                 "total_cents": 12999})
    client.post("/events", json={**base, "event_type": "order_paid", "items": [], "total_cents": 12999})
    client.post("/events", json={**base, "event_type": "order_shipped", "items": [], "total_cents": 12999})
    order = _wait_for_status(client, "ORD-1001", status="shipped")
    assert order["status"] == "shipped"
    assert order["event_count"] == 3


def test_replay_endpoint_lifecycle(client):
    client.post("/events", json={
        "event_type": "order_created", "order_id": "ORD-1001", "customer_id": "CUST-42",
        "items": [{"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999}],
        "total_cents": 12999, "currency": "USD", "version": 1,
    })
    _wait_for_status(client, "ORD-1001")
    resp = client.post("/replay", json={"reset_state": True})
    assert resp.status_code == 202
    request_id = resp.json()["request_id"]
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        status = client.get(f"/replay/{request_id}").json()
        if status["status"] == "completed":
            break
        time.sleep(0.05)
    else:
        raise AssertionError("replay never completed")
    order = client.get("/orders/ORD-1001").json()
    assert order["status"] == "created"
    assert order["event_count"] == 1
    assert client.get("/replay/99999").status_code == 404


def test_dlq_endpoints(client):
    # A ship-before-pay event is valid schema-wise, so the API accepts
    # it, but the consumer routes it to the DLQ.
    resp = client.post("/events", json={
        "event_type": "order_shipped", "order_id": "ORD-1001", "customer_id": "CUST-42",
        "items": [], "total_cents": 12999, "currency": "USD", "version": 1,
    })
    assert resp.status_code == 202
    _wait_for_lag_zero(client)
    messages = client.get("/dlq").json()
    assert len(messages) == 1
    assert "illegal transition" in messages[0]["failure_reason"]

    # Redrive still fails (order still does not exist) and returns to DLQ.
    resp = client.post("/dlq/redrive", json={"partition": 0, "offset": 0})
    assert resp.status_code == 200
    assert resp.json()["redriven"] is True
    _wait_for_lag_zero(client)
    assert len(client.get("/dlq").json()) == 2

    assert client.post("/dlq/redrive", json={"partition": 0, "offset": 99}).status_code == 404
