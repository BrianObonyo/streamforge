# Configuration reference

StreamForge binaries use environment-variable defaults for 12-factor deployment.
Command-line flags override environment values. Run a binary with `-h` for the
flags and defaults compiled into that binary.

## Shared broker and store settings

| Environment variable | Default | Used by | Meaning |
|---|---|---|---|
| `SF_BROKER` | `redpanda` | producer, processor | `memory` or `redpanda` |
| `SF_BROKERS` | `localhost:9092` | producer, processor | comma-separated Kafka seed brokers |
| `SF_TOPIC` | `events` | producer | broker topic |
| `SF_PARTITIONS` | `6` | producer, processor | partitions created for the topic |
| `SF_STORE` | `clickhouse` | processor, API | `memory` or `clickhouse` |
| `SF_CLICKHOUSE_URL` | `http://localhost:8123` | processor, API | ClickHouse HTTP endpoint |
| `SF_CLICKHOUSE_DB` | `streamforge` | processor, API | ClickHouse database |
| `SF_CLICKHOUSE_USER` | empty | processor, API | ClickHouse user |
| `SF_CLICKHOUSE_PASSWORD` | empty | processor, API | ClickHouse password |
| `SF_CODEC` | `json` | producer | `json` or `binary` |
| `SF_API_ADDR` | `:8080` | API | analytics HTTP listen address |
| `HOSTNAME` | system value | processor | default consumer member ID |

The processor creates `<topic>.dlq` for broker DLQ publication. The store
credentials must be able to create tables and insert/select rows. The processor
needs `CREATE`, `INSERT`, and `SELECT`; the API only needs `SELECT`.

## Producer

```text
producer [-broker memory|redpanda] [-brokers host1,host2] [-topic events]
         [-partitions 6] [-partitioner hash|jump|round_robin]
         [-generate=true] [-rate 1000] [-count 0] [-duration 0]
         [-seed <integer>] [-disorder 0.1] [-max-delay 3s]
         [-dup 0.02] [-poison 0.005] [-serve :8081]
         [-http-rate-limit 0] [-codec json|binary] [-log-level info]
```

- `-count 0` runs continuously; a positive count stops the generator.
- `-duration 0` is unlimited.
- `-rate 0` disables synthetic throttling.
- `-serve` enables `/v1/events`, `/healthz`, and `/metrics`.
- `-http-rate-limit` is an optional global events-per-second admission limit.
- Synthetic `-dup` and `-poison` probabilities are decimal fractions from 0 to 1.

## Processor

```text
processor [-topic events] [-group streamforge-processors]
          [-window 10s] [-slide 0] [-max-ooo 2s] [-lateness 5s]
          [-idle 3s] [-checkpoint-interval 5s] [-queue 4096]
          [-throttle 0] [-dedup-ttl 10m] [-dlq-too-late=false]
          [-broker memory|redpanda] [-brokers host1,host2]
          [-store memory|clickhouse] [-metrics-addr :9100]
```

Important relationships:

- `-slide 0` or `-slide == -window` is a tumbling window; other positive slides
  create a sliding window.
- `-max-ooo` controls watermark slack.
- `-lateness` retains a fired window for refinement.
- `-idle 0` disables idle-partition processing-time watermark fallback.
- `-queue` is per partition; it must exceed the low/high water configuration
  derived internally.
- `-dedup-ttl` is converted to the default 10-minute TTL if left at zero.
- `-throttle 0` disables AIMD; a positive value is the maximum events/second
  ceiling for the consumer.
- `-checkpoint-interval 0` disables periodic snapshots in normal task behavior;
  it is separate from the checkpoint written before an offset commit.

## Analytics API

```text
api [-addr :8080] [-store memory|clickhouse]
    [-clickhouse-url http://localhost:8123]
    [-clickhouse-db streamforge]
    [-clickhouse-user user] [-clickhouse-password secret]
    [-log-level info]
```

## Demo

The demo is a self-contained in-memory crash-recovery proof:

```text
demo [-duration 20s] [-rate 3000] [-partitions 6] [-members 2]
     [-kill-at 8s] [-revive-at 13s] [-disorder 0.25] [-max-delay 1500ms]
     [-dup 0.05] [-poison 0.02] [-seed 42] [-http :8080]
     [-store memory|clickhouse] [-codec json|binary] [-log-level warn]
```

Set `-http ""` to disable the demo analytics server. Set `-kill-at 0` or
`-revive-at 0` to disable those crash phases.

## Tracing

| Setting | Default | Meaning |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty | OTLP/HTTP base URL; empty disables tracing |
| `OTEL_SERVICE_NAME` | binary-specific default | resource `service.name` |
| `SF_TRACE_SAMPLE` | `0.01` | fraction of newly-created traces to sample |
| `-otlp-endpoint` | environment value | tracing flag override |
| `-service-name` | environment value | tracing flag override |

## Kafka transport

Kafka settings are read only by the `redpanda` adapter. See
[`security.md`](security.md) for the complete TLS/SASL reference.

| Environment variable | Default | Meaning |
|---|---|---|
| `SF_KAFKA_TLS` | `false` | enable TLS; must parse as a Boolean |
| `SF_KAFKA_TLS_CA` | empty | optional custom CA PEM |
| `SF_KAFKA_TLS_CERT` | empty | optional mTLS client certificate |
| `SF_KAFKA_TLS_KEY` | empty | required with client certificate |
| `SF_KAFKA_TLS_SERVER_NAME` | empty | optional certificate verification/SNI name |
| `SF_KAFKA_SASL_MECHANISM` | empty | `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512` |
| `SF_KAFKA_SASL_USERNAME` | empty | SASL username |
| `SF_KAFKA_SASL_PASSWORD` | empty | SASL password |
| `SF_KAFKA_SESSION_TIMEOUT` | `10s` | consumer session timeout |
| `SF_KAFKA_HEARTBEAT_INTERVAL` | `3s` | consumer heartbeat interval |

Certificate and key paths must exist inside the process/container. Prefer
environment or secret-manager injection over files containing secrets in Git.

## Live-test settings

These variables enable opt-in tests and are not required by application binaries:

| Environment variable | Meaning |
|---|---|
| `SF_TEST_CLICKHOUSE_URL` | live ClickHouse endpoint |
| `SF_TEST_CLICKHOUSE_USER` | live-test ClickHouse user |
| `SF_TEST_CLICKHOUSE_PASSWORD` | live-test ClickHouse password |
| `SF_TEST_BROKERS` | live Kafka/Redpanda seed brokers |
| `SF_TEST_REQUIRE_SASL` | require SASL configuration for live broker tests |
| `SF_TEST_REQUIRE_TLS` | require TLS configuration for live broker tests |
