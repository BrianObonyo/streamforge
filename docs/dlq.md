# Dead-letter queue API

Dead letters are recorded twice: the processor publishes an immutable audit record
to the broker DLQ topic, and stores implement the `DeadLetterStore` interface for
operator queries. ClickHouse uses a partitioned `dead_letters` table; `MemStore`
provides the same behavior for tests and the demo.

## API

```text
GET /v1/dlq?reason=poison_undecodable&topic=events&limit=100
GET /v1/dlq/counts?topic=events
```

- `reason` and `topic` are optional exact-match filters.
- `limit` accepts 1–1000 and defaults to 100.
- The API never exposes ClickHouse or broker error text.
- Payload and key bytes are JSON base64 in the API response.

Processor DLQ writes persist first, then publish to the broker topic. If
persistence or broker publication fails, sink-failure batches remain pending;
poison/invalid records are still measurable and logged but must not be treated
as safely stored until the configured DLQ destination succeeds.
