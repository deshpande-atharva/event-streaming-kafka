"""Fake broker behavior: ordering, offsets, groups, seek."""

from __future__ import annotations

from event_streaming.broker import FakeBroker
from event_streaming.config import Settings


def test_produce_assigns_dense_offsets():
    broker = FakeBroker()
    r1 = broker.produce("t", key=b"k", value=b"v1")
    r2 = broker.produce("t", key=b"k", value=b"v2")
    assert (r1.partition, r1.offset) == (0, 0)
    assert (r2.partition, r2.offset) == (0, 1)


def test_consume_in_order_and_commit_advances():
    broker = FakeBroker()
    broker.produce("t", key=b"k", value=b"v1")
    broker.produce("t", key=b"k", value=b"v2")
    consumer = broker.create_consumer("g1", ["t"])
    rec1 = consumer.poll(0.1)
    assert rec1 is not None and rec1.value == b"v1"
    consumer.commit(rec1)
    assert broker.group_offsets("g1", "t") == {0: 1}
    rec2 = consumer.poll(0.1)
    assert rec2 is not None and rec2.value == b"v2"
    assert consumer.poll(0.05) is None


def test_groups_are_independent():
    broker = FakeBroker()
    broker.produce("t", key=b"k", value=b"v1")
    c1 = broker.create_consumer("g1", ["t"])
    c2 = broker.create_consumer("g2", ["t"])
    assert c1.poll(0.1) is not None
    assert c2.poll(0.1) is not None  # g2 sees the same record


def test_seek_to_beginning_replays():
    broker = FakeBroker()
    broker.produce("t", key=b"k", value=b"v1")
    consumer = broker.create_consumer("g1", ["t"])
    assert consumer.poll(0.1) is not None
    assert consumer.poll(0.05) is None
    consumer.seek_to_beginning()
    rec = consumer.poll(0.1)
    assert rec is not None and rec.value == b"v1"


def test_reset_position_to_committed_redelivers():
    broker = FakeBroker()
    broker.produce("t", key=b"k", value=b"v1")
    consumer = broker.create_consumer("g1", ["t"])
    rec = consumer.poll(0.1)
    assert rec is not None
    # Crash before commit: position rewinds to the committed offset.
    consumer.reset_position_to_committed()
    rec2 = consumer.poll(0.1)
    assert rec2 is not None and rec2.offset == rec.offset


def test_end_offsets_and_read_record():
    broker = FakeBroker()
    broker.produce("t", key=b"k", value=b"v1")
    broker.produce("t", key=b"k", value=b"v2")
    assert broker.end_offsets("t") == {0: 2}
    rec = broker.read_record("t", 0, 1)
    assert rec is not None and rec.value == b"v2"
    assert broker.read_record("t", 0, 99) is None


def test_make_broker_fake_mode():
    from event_streaming.broker import make_broker

    assert isinstance(make_broker(Settings(broker_mode="fake")), FakeBroker)
