"""Configuration for the event-streaming service.

Every setting comes from the environment so the same code runs against
the local fake broker (tests / demo), a local Kafka on the user's
machine, or any other broker. No secrets are read here.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Runtime configuration, resolved once from the environment."""

    bootstrap_servers: str = "localhost:9092"
    broker_mode: str = "real"  # "real" (confluent-kafka) or "fake" (in-memory)
    orders_topic: str = "orders.events"
    dlq_topic: str = "orders.dlq"
    consumer_group: str = "order-processor"
    dlq_max_redrives: int = 3
    consumer_max_retries: int = 3
    sqlite_path: str = "data/event-streaming.db"
    api_host: str = "127.0.0.1"
    api_port: int = 8000

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            broker_mode=os.environ.get("EVENT_STREAMING_BROKER", "real").lower(),
            orders_topic=os.environ.get("ORDERS_TOPIC", "orders.events"),
            dlq_topic=os.environ.get("DLQ_TOPIC", "orders.dlq"),
            consumer_group=os.environ.get("CONSUMER_GROUP", "order-processor"),
            dlq_max_redrives=int(os.environ.get("DLQ_MAX_REDRIVES", "3")),
            consumer_max_retries=int(os.environ.get("CONSUMER_MAX_RETRIES", "3")),
            sqlite_path=os.environ.get("SQLITE_PATH", "data/event-streaming.db"),
            api_host=os.environ.get("API_HOST", "127.0.0.1"),
            api_port=int(os.environ.get("API_PORT", "8000")),
        )
