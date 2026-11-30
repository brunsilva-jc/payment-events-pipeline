# ADR-0001: Synthetic data, short retention, no backup

**Status:** accepted · 2026-11-30

## Context
The pipeline runs 24/7 on a personal VPS as a public demo. Every event comes from the built-in
traffic generator; there is no real payment, merchant or person behind the data.

## Decision
- No backup of Kafka, PostgreSQL, Prometheus or Grafana.
- Short retention everywhere: payments topic 24 h, DLQ 7 days, `payments` table 7 days
  (`payments prune` hourly), Prometheus 15 days / 2 GB.
- Everything that matters is in git: code, topics (created by `init-topics`), dashboards
  and datasources (provisioned). Losing the volumes costs only history.

## Consequences
- Disk use is bounded; the VPS can host the demo next to other projects.
- Recovery = `docker compose up -d`. The dashboard restarts with empty history.
- If the project ever handled real data, this ADR must be replaced before that happens.
