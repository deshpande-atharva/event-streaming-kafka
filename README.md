# Order Event Streaming with Kafka

A real event-driven order pipeline: producers emit order lifecycle
events to Kafka, a consumer builds a read model in SQLite, invalid
messages go to a dead-letter queue, and the whole log can be replayed
to rebuild the read model. Not a hello-world producer.

> **Live-broker status: NOT yet verified.** The Kafka broker runs on
> Docker Desktop and there is no Docker daemon in the build
> environment, so no live broker run has happened. Everything below
> that is marked *verified* was verified against the in-memory fake
> broker (same interface as the real client) and the local FastAPI
> service. The user-side runbook (`docs/runbook.md`) is the
> verification step for the real broker — run it and the numbers
> there will confirm the live path.

## What it does

- **Domain**: e-commerce order lifecycle. Events are `order_created`
  → `order_paid` → `order_shipped`, with `order_cancelled` and
  `order_refunded` branches. Full schema in `docs/event-schema.md`.
- **Producer**: `confluent-kafka` (librdkafka) idempotent producer
  (`enable.idempotence=true`, `acks=all`). Events are validated with
  Pydantic *before* publishing — an invalid event gets HTTP 422 and
  is never published.
- **Consumer**: validates every record, enforces the order state
  machine, dedupes by `event_id` in SQLite, applies the event to the
  read model, and only then commits the Kafka offset.
- **Dead-letter queue**: schema failures, illegal transitions, and
  retry exhaustion all route to `orders.dlq` with `x-*` headers
  explaining why. Nothing is silently dropped. DLQ listing and
  redrive are available via API and CLI.
- **Replay**: `POST /replay` (optionally with `reset_state=true`)
  rewinds the consumer to the beginning of the log and rebuilds the
  read model; the worker tracks completion against the log end
  offsets.
- **API**: FastAPI service — publish an event, read the order read
  model, consumer-group status (committed offsets, end offsets, lag),
  DLQ list/redrive, replay trigger and status.

## Architecture

```
POST /events ──► Pydantic validate ──► idempotent producer ──► orders.events (Kafka, 3 partitions)
                                                                          │
                                                          order-processor consumer group
                                                                          ▼
                                              validate → dedupe (event_id) → state machine
                                                                          │
                                              ┌─────────────┴──────────────┐
                                              ▼                          ▼
                                     read model (SQLite)          orders.dlq (on failure)
                                     orders / processed_events
```

The broker is behind one interface (`src/event_streaming/broker.py`):
`RealBroker` wraps `confluent-kafka`; `FakeBroker` is a deterministic
in-memory log with per-group committed offsets. Tests, the demo, and
the local API run use the fake broker; set
`EVENT_STREAMING_BROKER=real` (the default) for the real broker.

## Exactly-once semantics — stated precisely

What is implemented:

1. **Idempotent producer**: `enable.idempotence=true` + `acks=all`
   means a retried publish cannot duplicate a record within a
   producer session, and a record is only acknowledged once all
   in-sync replicas have it.
2. **Idempotent consumer**: every processed `event_id` is recorded
   in SQLite in the *same transaction* as the read-model update, so
   a redelivered event is detected and skipped — the read model is
   updated exactly once per event.
3. **Manual offset commit after processing**: offsets commit only
   after the event is applied, so a crash loses at most the commit,
   never the event.

What this is **not**: end-to-end exactly-once in the strict
transactional sense. No Kafka transactions span the
produce/consume/DLQ steps, and the offset commit is a separate
operation from the SQLite transaction. A crash between the SQLite
commit and the offset commit causes a redelivery — which the dedupe
absorbs, so the *effect* on the read model is exactly-once. The
honest label is **effectively-once processing** (at-least-once
delivery + idempotent consumption). The DLQ produce is also
non-transactional: a crash between processing and DLQ routing could
in principle route the same failure twice.

## Verified results

All numbers below come from real runs on 2026-12-03 (fake broker;
see `scripts/integration_run.py` for the reproducible run).

**Test suite — 46 passed** (`python -m pytest -q`, ~14 s):

| Area | Tests |
| --- | --- |
| Event schema validation | 12 |
| Fake broker (ordering, offsets, groups, seek) | 7 |
| Dedupe / idempotent consumption | 5 |
| DLQ routing + redrive + cap | 8 |
| Replay (with/without reset) | 3 |
| FastAPI service (fake broker, in-process worker) | 8 |
| docker-compose validation | 3 |

**Fake-broker integration run** (`scripts/integration_run.py`):

- 7 records produced (6 valid demo events + 1 invalid payload)
- Consumed: 6 `processed`, 1 `dlq_invalid`
- Read model: ORD-1001 `shipped` (3 events, total 22997),
  ORD-1002 `cancelled` (3 events, total 8999); 6 processed events
- DLQ: 1 message, `schema validation failed`
- Simulated crash (process without commit, rewind, re-consume):
  1 redelivery, outcome `duplicate`, processed count stays 7,
  ORD-1003 event count stays 1 — no double-apply
- Reset replay: `completed`; read model rebuilt identically
  (ORD-1001 shipped/3, ORD-1002 cancelled/3, ORD-1003 created/1);
  processed events 7; DLQ grows to 2 because the still-invalid
  payload is re-routed to the DLQ on replay (by design)

**Local FastAPI proof** (uvicorn + fake broker + in-process worker,
exercised over HTTP with curl):

- `GET /health` → `{"status":"ok","broker_mode":"fake"}`
- 3 events posted via `POST /events` → offsets 0, 1, 2; order
  ORD-1001 reached `shipped` with `event_count` 3
- Consumer-group status → committed 3, end 3, **lag 0**
- Ship-before-pay event → DLQ with
  `illegal transition: order_shipped for unknown order ORD-1002`
- Total-mismatch event → HTTP 422, never published
- `POST /replay` with `reset_state=true` → `completed` in ~1 s;
  order rebuilt identically; DLQ 2 after replay

**docker-compose validation**: the file parses (tested), uses
`apache/kafka:4.4.0` — verified as a real published tag on Docker
Hub on 2026-12-03 — in KRaft mode (no ZooKeeper).

## How to run

Local demo (no Docker needed — fake broker):

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
EVENT_STREAMING_BROKER=fake PYTHONPATH=src .venv/bin/uvicorn event_streaming.api:app --port 8000
```

Real broker (your machine, Docker Desktop) — **this is the step
that still needs to run**: see `docs/runbook.md` for the exact
commands: `docker compose up -d`, start the worker
(`python -m event_streaming.worker`) and the API, produce the demo
lifecycle, check the read model, DLQ, and replay.

## Project layout

```
docker-compose.yaml            Kafka 4.4.0, KRaft mode + topic setup
docs/
  runbook.md                   exact user-side commands + expected results
  event-schema.md              event envelope, state machine, DLQ headers
src/event_streaming/
  config.py                    env-based settings
  events.py                    Pydantic event schema + validation
  broker.py                    Broker interface, FakeBroker, RealBroker (confluent-kafka)
  store.py                     SQLite read model + idempotency log + replay control
  producer.py                  validating order producer
  consumer.py                  validate → dedupe → apply → commit; DLQ routing
  dlq.py                       DLQ listing + redrive (capped)
  replay.py                    replay-request servicing by the worker
  api.py                       FastAPI service
  worker.py                    consumer loop entrypoint
  cli.py                       DLQ inspector + demo producer CLI
tests/                         pytest: validation, dedupe, DLQ, replay, API, compose
scripts/integration_run.py     reproducible fake-broker end-to-end run
```

## Environment variables

| Variable | Default | Meaning |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker address |
| `EVENT_STREAMING_BROKER` | `real` | `real` (confluent-kafka) or `fake` (in-memory) |
| `ORDERS_TOPIC` / `DLQ_TOPIC` | `orders.events` / `orders.dlq` | Topic names |
| `CONSUMER_GROUP` | `order-processor` | Consumer group id |
| `DLQ_MAX_REDRIVES` | `3` | Redrive cap per DLQ message |
| `CONSUMER_MAX_RETRIES` | `3` | Processing retries before DLQ |
| `SQLITE_PATH` | `data/event-streaming.db` | Read-model / dedupe store |

## Honest limitations

- **Live Kafka broker not verified here** — no Docker in the build
  environment. The compose file is validated (parses, real image
  tag, KRaft config) and the code paths are tested against the fake
  broker, but the real-broker run is pending the runbook on the
  user's machine.
- **Effectively-once, not transactional exactly-once** (see above).
- **Fake broker is single-partition**; the real topics have 3
  partitions. Ordering is guaranteed per order (key = `order_id`),
  not across orders.
- **SQLite is the read model and dedupe store** — fine for a local
  pipeline, not a distributed deployment. The API and worker share
  one SQLite file (WAL mode).
- **No schema registry** — validation is Pydantic in the clients,
  not broker-enforced. A producer that bypasses this code could
  publish malformed JSON; the consumer still routes it to the DLQ.
```

## Tech used

Kafka (confluent-kafka client), FastAPI, Pydantic, SQLite, pytest,
Docker Compose (KRaft mode).
