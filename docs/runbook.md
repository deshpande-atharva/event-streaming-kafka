# Runbook — running the order event pipeline on your machine

This is the user-side verification step. The broker **cannot** run in
the build VM (no Docker there); everything below runs on your machine
with Docker Desktop 29.10.1. Each step has an expected result so you
can tell whether it worked.

Prerequisites: Docker Desktop running, Python 3.12, and this repo
cloned. All commands run from the repo root.

## 1. Install dependencies

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

## 2. Start Kafka (KRaft mode, no ZooKeeper)

```bash
docker compose up -d
docker compose ps
```

Expected: `event-streaming-kafka` is `healthy`, `event-streaming-kafka-init`
exits 0. The init container creates `orders.events` and `orders.dlq`
(3 partitions each).

Verify the broker and topics:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | head -5
```

Expected: the topic list shows `orders.events` and `orders.dlq`.

## 3. Start the worker (consumer) and the API

Two terminals. Terminal A — the worker:

```bash
PYTHONPATH=src .venv/bin/python -m event_streaming.worker
```

Expected: `worker started (group=order-processor, topic=orders.events)`.

Terminal B — the API:

```bash
PYTHONPATH=src .venv/bin/uvicorn event_streaming.api:app --host 127.0.0.1 --port 8000
```

Expected: `Uvicorn running on http://127.0.0.1:8000`. Check health:

```bash
curl -s http://127.0.0.1:8000/health
```

Expected: `{"status":"ok","broker_mode":"real","bootstrap_servers":"localhost:9092"}`.

## 4. Produce a demo lifecycle

```bash
PYTHONPATH=src .venv/bin/python -m event_streaming.cli produce-demo
```

Expected output (offsets may differ): 6 valid events produced
(`order_created` → `order_paid` → `order_shipped` for ORD-1001;
`order_created` → `order_paid` → `order_cancelled` for ORD-1002)
plus 1 deliberately invalid payload (`total_cents=-5`).

Verify the read model (the worker consumes within a second or two):

```bash
curl -s http://127.0.0.1:8000/orders
curl -s http://127.0.0.1:8000/consumer-groups/order-processor/status
```

Expected: ORD-1001 `shipped` (3 events), ORD-1002 `cancelled`
(3 events); consumer group lag `0`, committed offset `7`.

Verify the invalid payload landed in the DLQ, not silently dropped:

```bash
curl -s http://127.0.0.1:8000/dlq
PYTHONPATH=src .venv/bin/python -m event_streaming.cli dlq list
```

Expected: 1 DLQ message, `failure_reason` starting with
`schema validation failed`.

## 5. Exercise the API directly

Produce one event and watch it flow through:

```bash
curl -s -X POST http://127.0.0.1:8000/events -H 'Content-Type: application/json' -d '{
  "event_type": "order_created", "order_id": "ORD-1003", "customer_id": "CUST-99",
  "items": [{"sku": "HD-010", "quantity": 1, "unit_price_cents": 8999}],
  "total_cents": 8999, "currency": "USD", "version": 1
}'
sleep 2
curl -s http://127.0.0.1:8000/orders/ORD-1003
```

Expected: the order appears with status `created`. An invalid event
is rejected with HTTP 422 and never published — try it:

```bash
curl -s -X POST http://127.0.0.1:8000/events -H 'Content-Type: application/json' -d '{
  "event_type": "order_created", "order_id": "ORD-1004", "customer_id": "CUST-99",
  "items": [{"sku": "HD-010", "quantity": 1, "unit_price_cents": 8999}],
  "total_cents": 1, "currency": "USD", "version": 1
}'
```

Expected: HTTP 422, `total_cents 1 does not match sum of line items 8999`.

## 6. Replay (rebuild the read model from the event log)

```bash
curl -s -X POST http://127.0.0.1:8000/replay -H 'Content-Type: application/json' -d '{"reset_state": true}'
```

Expected: `{"request_id": 1, "status": "pending", "reset_state": true}`.
Then poll until it completes:

```bash
curl -s http://127.0.0.1:8000/replay/1
curl -s http://127.0.0.1:8000/orders
```

Expected: replay status `completed`; the orders are identical to
before the replay (same statuses, same event counts) — dedupe plus
the reset rebuild the same read model. Note: the still-invalid
payload is re-routed to the DLQ during replay, so `GET /dlq` grows
by one; that is by design (a replay cannot fix bad data).

Operator-driven replay without the API (stop the worker first with
Ctrl-C, then restart it with the flag):

```bash
PYTHONPATH=src .venv/bin/python -m event_streaming.worker --rebuild
```

## 7. Redrive a DLQ message

List the DLQ, then redrive one message by its offset:

```bash
curl -s http://127.0.0.1:8000/dlq
curl -s -X POST http://127.0.0.1:8000/dlq/redrive -H 'Content-Type: application/json' -d '{"partition": 0, "offset": 0}'
```

Expected: `{"redriven": true, ...}`. The redriven payload is
republished to `orders.events` with the same `event_id`; if it still
fails validation it returns to the DLQ with `redrive_count`
incremented, and after 3 redrives further redrives are refused
(HTTP 409). If the underlying problem was fixed (e.g. the order now
exists and is paid), the redriven event processes normally.

## 8. Observe the raw topics (optional)

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.events --from-beginning --max-messages 7
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group order-processor
```

## 9. Stop everything

```bash
# Ctrl-C the worker and the API, then:
docker compose down -v
```

## Troubleshooting

- **Worker logs `Connection refused` to localhost:9092**: the broker
  is not up yet — wait for `docker compose ps` to show healthy, then
  restart the worker.
- **API health shows `broker_mode: real` but produce hangs**: the
  producer flushes with a 30s timeout; check the broker is reachable
  with the `kafka-broker-api-versions.sh` command in step 2.
- **Replay stays `pending`**: the worker services replay requests;
  make sure the worker process is running.
- **Offsets differ from the examples above**: expected — offsets
  depend on how many events were produced before; the invariants are
  the statuses, event counts, and lag `0`.
