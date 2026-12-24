# Operations runbook

## Local prerequisites

For a source build, install Go 1.22+ and Python 3 for compose static validation.
Docker Compose is needed for the full local stack. Optional end-to-end tooling:

- Docker or a running ClickHouse
- k6
- Prometheus
- an OTLP/HTTP OpenTelemetry Collector
- Bash and curl for verification scripts

## Build and run

```bash
make lint
make test
make integration
make build
# Kafka/Redpanda support:
make redpanda-build
```

Default binaries use memory backing only where that binary requires it. The
producer and processor default to the Redpanda adapter and ClickHouse store,
while `make demo` runs the self-contained in-memory proof.

## Docker Compose

Start:

```bash
docker compose -f deployments/docker-compose.yml up -d --build
```

Stop and remove local volumes:

```bash
docker compose -f deployments/docker-compose.yml down -v
```

Endpoints:

| Component | Address |
|---|---|
| Ingestion | `http://localhost:8081/v1/events` |
| Analytics | `http://localhost:8080` |
| Prometheus | `http://localhost:9090` |
| Grafana | `http://localhost:3000` |
| Jaeger trace UI | `http://localhost:16686` |
| Redpanda Kafka | `localhost:19092` |
| ClickHouse | `http://localhost:8123` |

Scale processors:

```bash
docker compose -f deployments/docker-compose.yml up -d --scale processor=3
```

The Compose file creates a Redpanda topic through the application. The API
does not require broker connectivity. Kafka credentials are optional and must
be supplied through environment variables or secret mounts.

## Health checks

```bash
curl -fsS http://localhost:8081/healthz
curl -fsS http://localhost:8080/healthz
curl -fsS http://localhost:8080/readyz
curl -fsS http://localhost:9100/healthz
curl -fsS http://localhost:8080/metrics
```

Use `/healthz` for liveness and `/readyz` for store readiness. `/readyz` is
available on the API only and performs a real analytics-store query.

## Observability

Prometheus discovers processors and scrapes their metrics port. Grafana is
provisioned from `deployments/grafana/`. Dashboard and datasource provisioning
can be verified by `scripts/verify-compose.sh`.

The processor and producer expose counters and gauges including:

- `sf_ingest_published_total`, `sf_ingest_failed_total`, `sf_ingest_retries_total`
- `sf_events_processed_total{outcome=...}`
- `sf_window_results_total{kind=first|late_update}`
- `sf_queue_depth`, `sf_open_windows`, `sf_consumed_offset`
- `sf_paused_partitions`, `sf_throttle_rate`
- `sf_sink_errors_total{class=transient|permanent}`
- `sf_sink_rows_dead_lettered_total`
- `sf_offset_commits_total`, `sf_offset_commit_errors_total`
- `sf_state_checkpoints_total`, `sf_state_checkpoint_errors_total`
- `sf_rebalances_total`
- `sf_poll_errors_total`
- `sf_process_latency_seconds`, `sf_sink_write_seconds`
- `sf_trace_spans_exported_total`, `sf_trace_spans_dropped_total`,
  `sf_trace_export_errors_total`

High queue depth or sustained `sf_paused_partitions` indicates consumer capacity
is insufficient or a sink is slow/unavailable.

## Delivery recovery

Processors commit only safe offsets. A crash can replay retained broker records;
ClickHouse checkpoints additionally restore windows, watermarks, and dedup IDs.
Checkpoint state is not a complete alternative to broker log retention:

1. Keep broker records for the replay/checkpoint window.
2. Keep the consumer-group configuration and processor window flags stable.
3. Restore the latest snapshot before advancing the broker commit.
4. Investigate the replay span if `sf_consumer_lag` is unexpectedly high.

Changing window size, slide, lateness, idle timeout, or dedup settings requires
a new consumer group or an explicit migration; the checkpoint fingerprint blocks
implicit reuse of incompatible state.

## Dead letters

List poison, invalid, too-late, and sink-failure records:

```bash
curl -fsS 'http://localhost:8080/v1/dlq?topic=events&limit=100'
curl -fsS 'http://localhost:8080/v1/dlq/counts?topic=events'
```

The broker `<topic>.dlq` and ClickHouse `dead_letters` table are audit/storage
destinations. Persistence and broker publication must succeed before a record is
considered safely dead-lettered. Operational details are in
[`dlq.md`](dlq.md).

## Backup and retention

ClickHouse data uses a named Docker volume `chdata`. Back it up with a ClickHouse
native backup or export workflow appropriate to your deployment. StreamForge does
not automatically purge:

- `window_results`
- `late_stats`
- `processor_checkpoints`
- `dead_letters`

Create retention and compaction policies for those tables in production.
Checkpoint retention is especially important for abandoned consumer groups.

## Troubleshooting

| Symptom | Check |
|---|---|
| producer cannot connect | `SF_BROKER`, `SF_BROKERS`, broker port, TLS/SASL credentials |
| PLAIN SASL rejected | set `SF_KAFKA_TLS=true` and configure CA if needed |
| API is not ready | ClickHouse URL/user/password/database and table permissions |
| processor exits at startup | store supports checkpoints; Kafka topic/group settings are valid |
| partitions stay paused | sink readiness, `sf_sink_errors_total`, queue depth |
| lag grows after rebalance | retained offset replay, checkpoint restore, processor capacity |
| count differs after replay | dedup TTL and max-entry limits, late-window retention |
| Grafana has no data | Prometheus targets and `/metrics` on all service addresses |
| no trace links | `OTEL_EXPORTER_OTLP_ENDPOINT`, sampling, and payload `traceparent` |

## Verification commands

```bash
make test
make integration
make race
make redpanda-test
python3 scripts/check-compose.py ./bin
bash scripts/verify-compose.sh
```

Live-service tests require explicit environment variables:

```bash
SF_TEST_CLICKHOUSE_URL=http://localhost:8123 \
  go test -count=1 -v -run Live ./internal/storage/

SF_TEST_BROKERS=localhost:19092 \
  go test -tags redpanda -count=1 -v -run LiveBroker \
  ./internal/streaming/
```

The verification record and all known limitations are in
[`VERIFICATION.md`](VERIFICATION.md).
