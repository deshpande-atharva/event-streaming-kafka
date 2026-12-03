"""Shared fixtures: fake broker + fresh SQLite store per test."""

from __future__ import annotations

import pytest

from event_streaming.broker import FakeBroker
from event_streaming.config import Settings
from event_streaming.consumer import OrderConsumer
from event_streaming.producer import OrderProducer
from event_streaming.store import Store


@pytest.fixture
def settings() -> Settings:
    return Settings(broker_mode="fake", sqlite_path=":memory:")


@pytest.fixture
def broker() -> FakeBroker:
    return FakeBroker()


@pytest.fixture
def store(settings: Settings) -> Store:
    s = Store(settings.sqlite_path)
    yield s
    s.close()


@pytest.fixture
def producer(broker: FakeBroker, settings: Settings) -> OrderProducer:
    return OrderProducer(broker, settings)


@pytest.fixture
def consumer(broker: FakeBroker, store: Store, settings: Settings) -> OrderConsumer:
    c = OrderConsumer(broker, store, settings)
    c.start()
    yield c
    c.stop()


def drain(consumer: OrderConsumer, max_records: int = 100) -> list:
    """Poll until the topic is empty; return the outcomes."""
    outcomes = []
    for _ in range(max_records):
        outcome = consumer.poll_once(timeout_s=0.05)
        if outcome is None:
            break
        outcomes.append(outcome)
    return outcomes
