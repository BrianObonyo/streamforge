# HTTP API

StreamForge exposes separate ingestion and analytics endpoints. POST ingestion
uses the producer binary's optional `-serve` address (normally `:8081`). Read
side analytics use the API binary's `-addr` (normally `:8080`).

## Ingestion

### `POST /v1/events`

Accepts one event object or an array of 1–1000 event objects.

```json
{
  "id": "optional-unique-id",
  "kind": "iot",
  "key": "sensor-001",
  "value": 21.7,
  "event_time": "2026-12-24T19:30:00Z",
  "attrs": {"room": "lab"},
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
}
```

- `kind` must be `iot`, `clickstream`, or `market`.
- `key` is the partition key and must be non-empty.
- `id` is optional at the HTTP boundary: the server assigns a random ID when
  omitted. Clients should supply stable IDs for retry and deduplication semantics.
- `event_time` must be valid and no more than five minutes in the future.
- `value` must be finite.
- `traceparent` may come from the event or the HTTP `traceparent` header.
- One MiB and 1000-event request limits apply.
- Server-set `ingest_time` is not an input requirement.

Response status:

| Status | Meaning |
|---|---|
| `202 Accepted` | all events accepted |
| `207 Multi-Status` | accepted count plus per-item validation errors |
| `400 Bad Request` | malformed JSON or no valid events |
| `413 Payload Too Large` | request body exceeds 1 MiB |
| `429 Too Many Requests` | admission limit exceeded; includes `Retry-After: 1` |
| `502 Bad Gateway` | broker publish failed |
| `503 Service Unavailable` | ingestion handler has no publisher |

Success shape:

```json
{"accepted":2,"rejected":[{"index":1,"error":"invalid event: missing id"}]}
```

## Analytics

All analytics endpoints require `GET` or `HEAD`. Unknown methods return `405`.
Analytics and DLQ response bodies use JSON. Store failures return
`502 {"error":"analytics store unavailable"}` rather than exposing backend details.

Common time and filter parameters:

| Parameter | Meaning |
|---|---|
| `since` | positive Go duration ending at the server clock, e.g. `15m` or `1h` |
| `from` | RFC3339 lower bound; use instead of `since` |
| `to` | RFC3339 upper bound; requires `from` and must be later |
| `kind` | `iot`, `clickstream`, or `market` |
| `key` | event key, maximum 256 bytes |
| `limit` | endpoint-specific 1–10000 or 1–1000 limit |

If neither `from` nor `since` is supplied, the default is the previous hour.

### `GET /v1/summary`

Returns event totals, averages, minimum and maximum per kind.

```text
GET /v1/summary?kind=iot&key=sensor-001&since=15m
```

Response fields include `from`, `to`, `total_events`, and `categories`.

### `GET /v1/series`

Returns per-window time-series points. The common `kind`, `key`, `from`, `to`,
and `since` filters apply; `limit` supports 1–10000.

### `GET /v1/throughput`

```text
GET /v1/throughput?window=60s
```

`window` must be 1 second through 24 hours. The response contains
`window_seconds`, `events`, `events_per_second`, and a note. This number counts
closed store windows and is not a live instantaneous rate; use Prometheus
`sf_events_processed_total` for live rates.

### `GET /v1/late`

Returns `total`, `on_time`, `late_accepted`, `dropped_too_late`,
`late_fraction`, `dropped_fraction`, and `max_lateness_ms`.

### `GET /v1/dlq`

```text
GET /v1/dlq?reason=poison_undecodable&topic=events&limit=100
```

Supported reasons:

- `poison_undecodable`
- `invalid_event`
- `too_late`
- `sink_failure`

`topic` is an exact-match filter. The payload and key are returned with JSON
base64 encoding. Backend error text is never exposed.

### `GET /v1/dlq/counts`

Returns dead-letter counts. It supports the same `reason` and `topic` filters
and does not use `limit`.

## Health and metrics

| Endpoint | API binary | Producer binary | Processor binary |
|---|---|---|---|
| `/healthz` | liveness; always success if serving | liveness | liveness |
| `/readyz` | readiness; executes a real store query | not exposed | not exposed |
| `/metrics` | API/registry metrics | producer registry | processor registry |

Readiness returns `200 ready\n` only when the store answers. `/metrics` uses
Prometheus text exposition format 0.0.4.
