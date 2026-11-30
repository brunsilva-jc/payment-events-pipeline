# Runbook

Production: one VPS, Docker Compose, `deploy/compose.prod.yml`. Public dashboard behind the
machine's Caddy (repository `infra-edge`, site file `sites/pipeline.caddy`).

```bash
cd /srv/payment-events-pipeline
C="docker compose --env-file deploy/.env -f deploy/compose.prod.yml"
```

## Deploy / update
```bash
git pull && $C up -d --build
$C ps                                  # all Up; kafka and postgres (healthy)
```
First time: `cp deploy/.env.example deploy/.env`, fill it, then reload Caddy in `/srv/edge`.

## Health in 30 seconds
| Check | Command | Expected |
|---|---|---|
| Containers | `$C ps` | 8 running, 0 restarting |
| Guarantees | `$C exec postgres psql -U payments -Atc "select count(*), count(distinct event_id) from payments"` | the two numbers are equal |
| Scrape | dashboard → Throughput | ≈ 2 msg/s |
| Lag | dashboard → Total consumer lag | single digits |

## Incidents
**Lag keeps growing.** Consumers alive? `$C logs --tail 50 consumer`. Database down? The consumer
retries and pauses instead of dead-lettering (by design); fix Postgres and lag drains by itself.

**DLQ ratio jumps.** Expected ≈ 0.5 % (the generator sends poison messages on purpose). Much
higher means a contract change or a bug: inspect headers in the DLQ
(`$C exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic payments.events.dlq --from-beginning --max-messages 5 --property print.headers=true`),
fix, then `$C run --rm traffic replay-dlq`.

**Kafka will not start.** `$C logs kafka`. A corrupted volume after a hard stop: the data is
synthetic (ADR-0001), so `$C down` + `docker volume rm payment-events-pipeline_kafka-data` + `$C up -d`.

**Dashboard blank.** Prometheus up? `$C logs prometheus`. Hit its memory limit (heavy query)?
It restarts by itself; history survives in its volume.

## Stop everything
`$C down` keeps volumes. `$C down -v` deletes all history (fine, see ADR-0001).
Never filter containers by image to remove them: other projects on the machine share images.
