# Payment Events Pipeline

[![Live dashboard](https://img.shields.io/badge/live-dashboard-f46800?style=for-the-badge&logo=grafana&logoColor=white)](https://pipeline.169-58-204-164.sslip.io/d/payments-pipeline/payment-events-pipeline)

> **Live:** this pipeline runs 24/7 on my VPS with synthetic traffic (~2 payments/s, with
> duplicates and poison messages on purpose). The Grafana dashboard is public and read-only.

Kafka consumer for payment events, built to make the hard parts of event processing explicit:
**delivery semantics, idempotency, failure classification, dead-lettering and observability.**

```
 producer ──► payments.events (3 partitions, key = merchant) ──► consumer group (2 replicas)
                                                                    │
                          ┌───────── valid ─────────────────────────┤
                          ▼                                         │ invalid / rejected
                PostgreSQL (event_id PK,                            ▼
                ON CONFLICT DO NOTHING)                 payments.events.dlq ──► replay-dlq
                                                                    
 every replica ──► /metrics ──► Prometheus ──► Grafana dashboard
```

## Design decisions

| Decision | Why |
|---|---|
| **Manual offset commit after the write** (`enable.auto.commit=false`) | At-least-once: a crash between write and commit redelivers, it never loses |
| **Idempotent write** — `event_id` primary key + `ON CONFLICT DO NOTHING` | Redelivery and producer duplicates are absorbed; a payment is never stored twice |
| **Key = merchant id** | All events of a merchant land on one partition, so they are processed in order |
| **Two failure classes** | *Permanent* (invalid payload, data rejected by the DB) → DLQ. *Transient* (DB down) → retry with exponential backoff; if still failing, **do not commit**, seek back and pause. An outage must not flood the DLQ with valid messages |
| **DLQ keeps the original bytes + headers** (reason, error, source topic/partition/offset) | Every dead letter is traceable and replayable (`payments replay-dlq`) |
| **DLQ publish waits for the broker ack** before the source offset is committed | A dead letter is never lost in between |
| **Idempotent producer** (`enable.idempotence`, `acks=all`) | Producer retries don't create duplicates on the broker |
| **Cooperative-sticky rebalancing** + graceful SIGTERM | Scaling or deploying a replica doesn't stop the whole group |
| **Low-cardinality metric labels** | Never label by event or merchant id — that would explode Prometheus series |
| **Structured JSON logs (Loguru)** with partition, offset and event_id | Ready for ELK / Splunk; one event is traceable end-to-end |

Why not Kafka exactly-once? Kafka transactions cover Kafka → Kafka. With an external database, the
practical equivalent is **at-least-once + idempotent writes**, which is what this does.

## Run it

Requirements: Docker. Optional for local development: [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d --build            # Kafka (KRaft), Postgres, 2 consumers, Prometheus, Grafana
docker compose run --rm producer        # 2,000 fake payments, with 5% duplicates and 1% poison messages
```

| What | Where |
|---|---|
| Grafana dashboard | http://localhost:3000 → Payments → *Payment events pipeline* |
| Prometheus | http://localhost:9090 |
| Kafka UI (topics, consumer group lag, DLQ headers) | http://localhost:8088 |
| Postgres | `localhost:55432`, user/password/db `payments` |

```bash
# See the guarantees hold
docker compose exec postgres psql -U payments -c "select count(*), count(distinct event_id) from payments;"

# Watch a rebalance: scale the group and read the logs
docker compose up -d --scale consumer=3 && docker compose logs -f consumer

# Simulate a database outage: messages are retried and redelivered, NOT dead-lettered
docker compose stop postgres; docker compose run --rm producer produce --count 50
docker compose start postgres            # consumers catch up; lag goes back to 0

# Replay the DLQ (after fixing the root cause)
docker compose run --rm producer replay-dlq
```

## Production

`deploy/compose.prod.yml` runs the same stack on a single VPS next to other projects: no host
ports, memory ceilings on every container, short retention, continuous traffic and an hourly prune.
Only Grafana is exposed, read-only, through the machine's reverse proxy.
Operations: [`docs/runbook.md`](docs/runbook.md) · decisions: [`docs/adr/`](docs/adr/) ·
measurements: [`docs/experimentos/`](docs/experimentos/).

## Develop

```bash
uv sync
uv run pytest                 # processing rules, with in-memory fakes (no Kafka needed)
uv run ruff check . && uv run mypy src
cp .env.example .env          # run the CLI on the host against the compose stack
uv run payments --help
```

## Layout

```
src/payments_pipeline/
  models.py       PaymentEvent contract (Pydantic) — event_id is the idempotency key
  processor.py    business handling of one message; no Kafka imports, fully unit-tested
  consumer.py     poll loop: commit, seek-back redelivery, lag metric, graceful shutdown
  kafka.py        confluent-kafka configs, topic creation, DLQ publisher
  repository.py   PostgreSQL with connection pool; maps DB errors to transient/permanent
  metrics.py      Prometheus metrics
  cli.py          Typer CLI: init-topics | produce | consume | replay-dlq
observability/    Prometheus scrape config, Grafana datasource + dashboard (provisioned)
```

## Next steps
- Batch / asynchronous commits for throughput, committing the highest contiguous offset
- An `asyncio` variant (aiokafka + psycopg async) to compare throughput and complexity
- Schema Registry (Avro/Protobuf) for contract evolution
- Kubernetes manifests: Deployment with readiness probe, `terminationGracePeriodSeconds`, HPA on consumer lag
- Alert rules: lag growing for 5 min, DLQ ratio > 1%, p99 above SLO
