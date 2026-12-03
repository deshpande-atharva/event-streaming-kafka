"""FastAPI service over the order event pipeline.

Endpoints:

- ``GET /health`` — service + broker mode.
- ``POST /events`` — validate and publish one order event (422 on a
  schema violation; nothing invalid is ever published).
- ``GET /orders`` / ``GET /orders/{order_id}`` — the read model.
- ``GET /consumer-groups/{group_id}/status`` — committed offsets,
  end offsets, and lag per partition.
- ``GET /dlq`` — list dead-letter messages.
- ``POST /dlq/redrive`` — republish one DLQ message to the main topic.
- ``POST /replay`` — request a replay (optionally rebuilding the
  read model); ``GET /replay/{request_id}`` — request status.

The service holds one shared :class:`ServiceContext` (broker, store,
producer). With the fake broker, a worker thread runs in-process so
the demo is fully self-contained; with a real broker the worker is
a separate process (see ``worker.py``) sharing the Kafka topics and
the SQLite file.
"""

from __future__ import annotations

import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .broker import Broker, make_broker
from .config import Settings
from .consumer import OrderConsumer
from .dlq import list_dlq, redrive
from .events import OrderEvent
from .producer import OrderProducer
from .store import Store


class ServiceContext:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.broker: Broker = make_broker(settings)
        self.store = Store(settings.sqlite_path)
        self.producer = OrderProducer(self.broker, settings)
        self._worker: OrderConsumer | None = None
        self._worker_thread: threading.Thread | None = None

    def start_in_process_worker(self) -> None:
        """Run the consumer loop in a background thread (fake-broker
        demo mode only)."""
        if self._worker_thread is not None:
            return
        self._worker = OrderConsumer(self.broker, self.store, self.settings)
        self._worker_thread = threading.Thread(
            target=self._worker.run_forever, name="order-worker", daemon=True
        )
        self._worker_thread.start()

    def stop(self) -> None:
        if self._worker is not None:
            self._worker.stop()
        if self._worker_thread is not None:
            self._worker_thread.join(timeout=5)
        self.broker.close()
        self.store.close()


class ReplayRequest(BaseModel):
    reset_state: bool = Field(
        default=False,
        description="If true, clear the read model and idempotency log before replaying.",
    )


class RedriveRequest(BaseModel):
    partition: int = 0
    offset: int


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    ctx = ServiceContext(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):  # type: ignore[no-untyped-def]
        if settings.broker_mode == "fake":
            ctx.start_in_process_worker()
        yield
        ctx.stop()

    app = FastAPI(title="Order Event Streaming API", lifespan=lifespan)
    app.state.ctx = ctx

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "broker_mode": settings.broker_mode,
                "bootstrap_servers": settings.bootstrap_servers}

    @app.post("/events", status_code=202)
    def publish_event(event: OrderEvent) -> dict[str, object]:
        result = ctx.producer.publish(event)
        return {
            "event_id": str(event.event_id),
            "event_type": event.event_type.value,
            "order_id": event.order_id,
            "topic": result.topic,
            "partition": result.partition,
            "offset": result.offset,
        }

    @app.get("/orders")
    def list_orders() -> list[dict[str, object]]:
        return [o.to_dict() for o in ctx.store.list_orders()]

    @app.get("/orders/{order_id}")
    def get_order(order_id: str) -> dict[str, object]:
        order = ctx.store.get_order(order_id)
        if order is None:
            raise HTTPException(status_code=404, detail=f"order {order_id} not found")
        return order.to_dict()

    @app.get("/consumer-groups/{group_id}/status")
    def consumer_group_status(group_id: str) -> dict[str, object]:
        committed = ctx.broker.group_offsets(group_id, settings.orders_topic)
        end = ctx.broker.end_offsets(settings.orders_topic)
        partitions = sorted(set(committed) | set(end))
        return {
            "group_id": group_id,
            "topic": settings.orders_topic,
            "partitions": [
                {
                    "partition": p,
                    "committed_offset": committed.get(p, 0),
                    "end_offset": end.get(p, 0),
                    "lag": end.get(p, 0) - committed.get(p, 0),
                }
                for p in partitions
            ],
        }

    @app.get("/dlq")
    def list_dlq_messages(limit: int = 100) -> list[dict[str, object]]:
        return [m.to_dict() for m in list_dlq(ctx.broker, settings, limit=limit)]

    @app.post("/dlq/redrive")
    def redrive_message(body: RedriveRequest) -> dict[str, object]:
        try:
            return redrive(ctx.broker, settings, body.partition, body.offset)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/replay", status_code=202)
    def request_replay(body: ReplayRequest) -> dict[str, object]:
        request_id = ctx.store.create_replay_request(reset_state=body.reset_state)
        return {"request_id": request_id, "status": "pending", "reset_state": body.reset_state}

    @app.get("/replay/{request_id}")
    def replay_status(request_id: int) -> dict[str, object]:
        request = ctx.store.get_replay_request(request_id)
        if request is None:
            raise HTTPException(status_code=404, detail=f"replay request {request_id} not found")
        return {
            "request_id": request["id"],
            "reset_state": bool(request["reset_state"]),
            "status": request["status"],
            "created_at": request["created_at"],
            "completed_at": request["completed_at"],
        }

    return app


app = create_app()
