"""SQLite store: the read model, the idempotency log, and replay requests.

Three tables, one file:

- ``orders`` — the read model: one row per order, updated as events
  are processed. This is what the API serves.
- ``processed_events`` — the idempotency log: every ``event_id`` that
  has been applied, with the order and event type. A redelivered
  event is detected here and skipped, which is what makes
  consumption effectively-once.
- ``replay_requests`` — control table: the API writes a row, the
  worker picks it up and replays the event log from the beginning.

The read-model update and the idempotency insert happen in a single
SQLite transaction, so an event is never applied twice and never
applied without being recorded as processed. WAL mode is on so the
API process and the worker process can share one file.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .events import EventType, OrderEvent


@dataclass
class OrderState:
    order_id: str
    customer_id: str
    status: str
    total_cents: int
    currency: str
    items: list[dict[str, Any]]
    created_at: str
    updated_at: str
    last_event_id: str
    event_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "customer_id": self.customer_id,
            "status": self.status,
            "total_cents": self.total_cents,
            "currency": self.currency,
            "items": self.items,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "last_event_id": self.last_event_id,
            "event_count": self.event_count,
        }


# Allowed state transitions, keyed by event type. ``None`` means the
# order must not exist yet (creation).
ALLOWED_TRANSITIONS: dict[EventType, set[str] | None] = {
    EventType.ORDER_CREATED: None,
    EventType.ORDER_PAID: {"created"},
    EventType.ORDER_SHIPPED: {"paid"},
    EventType.ORDER_CANCELLED: {"created", "paid"},
    EventType.ORDER_REFUNDED: {"paid", "shipped"},
}

# Status the order ends up in after each event type.
STATUS_AFTER: dict[EventType, str] = {
    EventType.ORDER_CREATED: "created",
    EventType.ORDER_PAID: "paid",
    EventType.ORDER_SHIPPED: "shipped",
    EventType.ORDER_CANCELLED: "cancelled",
    EventType.ORDER_REFUNDED: "refunded",
}


def validate_transition(event: OrderEvent, current_status: str | None) -> str | None:
    """Return an error string if the event cannot apply to the order's
    current status, else ``None``. ``current_status=None`` means the
    order does not exist yet."""
    allowed = ALLOWED_TRANSITIONS[event.event_type]
    if allowed is None:
        if current_status is not None:
            return (
                f"order_created for existing order {event.order_id} "
                f"(current status {current_status})"
            )
        return None
    if current_status is None:
        return f"{event.event_type.value} for unknown order {event.order_id}"
    if current_status not in allowed:
        return (
            f"cannot apply {event.event_type.value} to order "
            f"{event.order_id} in status {current_status}"
        )
    return None


class Store:
    """SQLite-backed read model + idempotency log + replay control."""

    def __init__(self, path: str | Path = ":memory:") -> None:
        self._path = str(path)
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    customer_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    total_cents INTEGER NOT NULL,
                    currency TEXT NOT NULL,
                    items_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    last_event_id TEXT NOT NULL,
                    event_count INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    processed_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS replay_requests (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    reset_state INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'pending',
                    target_offsets_json TEXT,
                    created_at TEXT NOT NULL,
                    completed_at TEXT
                );
                """
            )
            self._conn.commit()

    # -- idempotency ----------------------------------------------------
    def is_processed(self, event_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)
            ).fetchone()
            return row is not None

    # -- read model -----------------------------------------------------
    def get_order(self, order_id: str) -> OrderState | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM orders WHERE order_id = ?", (order_id,)
            ).fetchone()
        if row is None:
            return None
        return self._row_to_order(row)

    def list_orders(self) -> list[OrderState]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM orders ORDER BY created_at").fetchall()
        return [self._row_to_order(r) for r in rows]

    @staticmethod
    def _row_to_order(row: sqlite3.Row) -> OrderState:
        return OrderState(
            order_id=row["order_id"],
            customer_id=row["customer_id"],
            status=row["status"],
            total_cents=row["total_cents"],
            currency=row["currency"],
            items=json.loads(row["items_json"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            last_event_id=row["last_event_id"],
            event_count=row["event_count"],
        )

    def apply_event(self, event: OrderEvent) -> OrderState:
        """Apply an event to the read model and record it as processed,
        atomically in one transaction. Callers must have already
        checked ``is_processed`` and the state transition."""
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            try:
                existing = self._conn.execute(
                    "SELECT * FROM orders WHERE order_id = ?", (event.order_id,)
                ).fetchone()
                if existing is None:
                    self._conn.execute(
                        """INSERT INTO orders
                           (order_id, customer_id, status, total_cents, currency,
                            items_json, created_at, updated_at, last_event_id, event_count)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)""",
                        (
                            event.order_id,
                            event.customer_id,
                            STATUS_AFTER[event.event_type],
                            event.total_cents,
                            event.currency,
                            json.dumps([i.model_dump() for i in event.items]),
                            now,
                            now,
                            str(event.event_id),
                        ),
                    )
                else:
                    # A paid event must carry the same total as the order.
                    if event.event_type == EventType.ORDER_PAID and (
                        event.total_cents != existing["total_cents"]
                    ):
                        raise ValueError(
                            f"order_paid total {event.total_cents} does not match "
                            f"order total {existing['total_cents']}"
                        )
                    self._conn.execute(
                        """UPDATE orders SET status = ?, updated_at = ?,
                           last_event_id = ?, event_count = event_count + 1
                           WHERE order_id = ?""",
                        (STATUS_AFTER[event.event_type], now, str(event.event_id), event.order_id),
                    )
                self._conn.execute(
                    "INSERT INTO processed_events (event_id, order_id, event_type, processed_at)"
                    " VALUES (?, ?, ?, ?)",
                    (str(event.event_id), event.order_id, event.event_type.value, now),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        order = self.get_order(event.order_id)
        assert order is not None
        return order

    def processed_count(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]

    def clear_state(self) -> None:
        """Drop the read model and the idempotency log (replay rebuild)."""
        with self._lock:
            self._conn.execute("DELETE FROM orders")
            self._conn.execute("DELETE FROM processed_events")
            self._conn.commit()

    # -- replay requests -------------------------------------------------
    def create_replay_request(self, reset_state: bool) -> int:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO replay_requests (reset_state, status, created_at)"
                " VALUES (?, 'pending', ?)",
                (1 if reset_state else 0, now),
            )
            self._conn.commit()
            return cur.lastrowid

    def pending_replay_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM replay_requests WHERE status = 'pending' ORDER BY id"
            ).fetchall()
        return [dict(r) for r in rows]

    def get_replay_request(self, request_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM replay_requests WHERE id = ?", (request_id,)
            ).fetchone()
        return dict(row) if row else None

    def mark_replay_started(self, request_id: int, target_offsets: dict[int, int]) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE replay_requests SET status = 'in_progress',"
                " target_offsets_json = ? WHERE id = ?",
                (json.dumps({str(k): v for k, v in target_offsets.items()}), request_id),
            )
            self._conn.commit()

    def mark_replay_completed(self, request_id: int) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            self._conn.execute(
                "UPDATE replay_requests SET status = 'completed', completed_at = ?"
                " WHERE id = ?",
                (now, request_id),
            )
            self._conn.commit()

    def in_progress_replay_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM replay_requests WHERE status = 'in_progress' ORDER BY id"
            ).fetchall()
        return [dict(r) for r in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
