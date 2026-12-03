"""Replay: rebuild the read model from the event log.

Replay is requested through the API (``POST /replay``), which writes
a row to the ``replay_requests`` control table. The worker picks the
row up on its next loop iteration and:

1. Optionally clears the read model *and* the idempotency log
   (``reset_state=true``). Without this, dedupe would skip every
   already-processed event and the replay would be a no-op — the
   standard "rebuild the read model" pattern requires the reset.
2. Resets the consumer to the beginning of ``orders.events`` —
   rewinding both the read position and the group's committed
   offsets, so reprocessing re-commits from offset 0.
3. Reprocesses the log. The request is marked ``completed`` once
   the consumer has caught up to the end offsets captured at seek
   time.

Without ``reset_state``, a replay only applies events the consumer
has never seen (e.g. events that landed while the worker was down
before a fix) — duplicates are still skipped by the idempotency log.
"""

from __future__ import annotations

import json
import logging

from .broker import Broker, Consumer
from .config import Settings
from .store import Store

logger = logging.getLogger(__name__)


def service_replay_requests(
    broker: Broker, store: Store, settings: Settings, consumer: Consumer | None
) -> None:
    """Handle pending and in-progress replay requests. Called once per
    worker loop iteration; safe to call when no requests exist."""
    if consumer is None:
        return

    for request in store.pending_replay_requests():
        request_id = request["id"]
        if request["reset_state"]:
            store.clear_state()
            logger.info("replay %d: cleared read model + idempotency log", request_id)
        consumer.reset_to_beginning()
        target_offsets = broker.end_offsets(settings.orders_topic)
        store.mark_replay_started(request_id, target_offsets)
        logger.info("replay %d: seeking to beginning, target offsets %s", request_id, target_offsets)

    for request in store.in_progress_replay_requests():
        request_id = request["id"]
        target_offsets = {
            int(k): v for k, v in json.loads(request["target_offsets_json"] or "{}").items()
        }
        committed = consumer.committed_offsets()
        # committed_offsets() keys are (topic, partition); the target
        # offsets are per partition of the orders topic.
        done = all(
            committed.get((settings.orders_topic, partition), 0) >= target
            for partition, target in target_offsets.items()
        )
        if done:
            store.mark_replay_completed(request_id)
            logger.info("replay %d: completed", request_id)
