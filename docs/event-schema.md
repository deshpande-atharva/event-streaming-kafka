# Event schema

Domain: an e-commerce order lifecycle. One topic carries every event;
the Kafka message key is the `order_id`, so all events for one order
land on the same partition and stay in order.

Topics:

| Topic | Purpose |
| --- | --- |
| `orders.events` | Order lifecycle events (3 partitions) |
| `orders.dlq` | Dead-letter queue: failed validation, illegal transitions, exhausted retries (3 partitions) |

## Envelope

Every event on `orders.events` is a JSON object validated by the
Pydantic model `OrderEvent` (`src/event_streaming/events.py`) on
both produce and consume:

| Field | Type | Notes |
| --- | --- | --- |
| `event_id` | UUID | Globally unique; the consumer idempotency key |
| `event_type` | enum | `order_created` \| `order_paid` \| `order_shipped` \| `order_cancelled` \| `order_refunded` |
| `order_id` | string | Business key, e.g. `ORD-1001`; Kafka message key. Pattern `^[A-Za-z0-9][A-Za-z0-9\-_]*$` |
| `customer_id` | string | e.g. `CUST-42` |
| `items` | array of `{sku, quantity, unit_price_cents}` | Required, non-empty for `order_created`; optional otherwise. `quantity > 0`, `unit_price_cents >= 0` |
| `total_cents` | integer | Order total in minor units. For `order_created` must equal the sum of the line items exactly |
| `currency` | string | ISO 4217; only `USD` is supported |
| `occurred_at` | datetime | When the business event happened (UTC) |
| `version` | integer | Schema version, currently `1` |

Unknown fields are rejected (`extra: forbid`).

## Example

```json
{
  "event_id": "b51e3794-7540-43d3-90b6-2a66a400cd5b",
  "event_type": "order_created",
  "order_id": "ORD-1001",
  "customer_id": "CUST-42",
  "items": [
    {"sku": "KB-001", "quantity": 1, "unit_price_cents": 12999},
    {"sku": "MS-002", "quantity": 2, "unit_price_cents": 4999}
  ],
  "total_cents": 22997,
  "currency": "USD",
  "occurred_at": "2026-12-03T19:53:05Z",
  "version": 1
}
```

## State machine

The consumer enforces these transitions; an illegal transition goes
to the DLQ instead of being applied:

| Event | Allowed from status |
| --- | --- |
| `order_created` | order must not exist yet |
| `order_paid` | `created` (and the paid total must equal the order total) |
| `order_shipped` | `paid` |
| `order_cancelled` | `created`, `paid` |
| `order_refunded` | `paid`, `shipped` |

## DLQ record headers

Every DLQ record carries the original payload plus headers:

| Header | Meaning |
| --- | --- |
| `x-original-topic` | Topic the record came from (`orders.events`) |
| `x-original-partition` / `x-original-offset` | Where it came from |
| `x-failure-reason` | Why it failed (validation error, illegal transition, retry exhaustion) |
| `x-redrive-count` | How many times it has been redriven (capped at `DLQ_MAX_REDRIVES`, default 3) |
