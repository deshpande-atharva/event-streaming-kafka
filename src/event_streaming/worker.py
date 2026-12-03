"""Worker entrypoint: run the order consumer loop.

Usage (against the real broker on the user's machine)::

    python -m event_streaming.worker            # consume until Ctrl-C
    python -m event_streaming.worker --replay-from-earliest
    python -m event_streaming.worker --rebuild  # clear read model, replay all

``--replay-from-earliest`` / ``--rebuild`` are one-shot flags for
operator-driven replays; the API-driven path is the replay-request
control table (see :mod:`event_streaming.replay`).
"""

from __future__ import annotations

import argparse
import logging
import signal

from .broker import make_broker
from .config import Settings
from .consumer import OrderConsumer
from .store import Store

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="Order event consumer worker")
    parser.add_argument("--replay-from-earliest", action="store_true",
                        help="seek to the beginning of the topic on start")
    parser.add_argument("--rebuild", action="store_true",
                        help="clear the read model + idempotency log, then replay from the beginning")
    args = parser.parse_args()

    settings = Settings.from_env()
    broker = make_broker(settings)
    store = Store(settings.sqlite_path)
    consumer = OrderConsumer(broker, store, settings)

    if args.rebuild:
        store.clear_state()
        logger.info("cleared read model + idempotency log")
    consumer.start()
    if args.replay_from_earliest or args.rebuild:
        assert consumer._consumer is not None
        consumer._consumer.reset_to_beginning()
        logger.info("reset to beginning of %s", settings.orders_topic)

    stop = False

    def _handle_signal(signum: int, frame: object) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    logger.info("worker started (group=%s, topic=%s)", settings.consumer_group, settings.orders_topic)
    try:
        while not stop:
            outcome = consumer.poll_once(timeout_s=0.5)
            if outcome is not None:
                logger.info("record: %s order=%s %s", outcome.action, outcome.order_id, outcome.detail)
            from .replay import service_replay_requests

            service_replay_requests(broker, store, settings, consumer._consumer)
    finally:
        consumer.stop()
        broker.close()
        store.close()
        logger.info("worker stopped")


if __name__ == "__main__":
    main()
