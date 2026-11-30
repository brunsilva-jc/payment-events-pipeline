# ADR-0002: At-least-once delivery + idempotent writes instead of exactly-once

**Status:** accepted · 2026-10-06 (recorded 2026-11-30)

## Context
Payments must never be lost and never be stored twice. Kafka offers exactly-once semantics (EOS),
but its transactions only cover Kafka → Kafka. The sink here is PostgreSQL.

## Options
1. **Auto-commit** — simple, but a crash after commit and before the write loses the event.
2. **Kafka EOS** — does not include the external database; would still need deduplication.
3. **Manual commit after the write + idempotent write** — a crash between write and commit
   redelivers; the database absorbs the duplicate.
4. **Outbox / transactional offsets in the database** — store offsets in the same transaction as
   the row. Exactly-once end to end, but couples offset management to the DB.

## Decision
Option 3: `enable.auto.commit=false`, commit after the write, `event_id` primary key with
`ON CONFLICT DO NOTHING`. Producer runs with `enable.idempotence=true` and `acks=all`.

## Consequences
- Zero loss and zero duplicates in the table, verified by `count(*) = count(distinct event_id)`.
- Redeliveries are visible as a metric (`duplicate` outcome) instead of being hidden.
- Option 4 is the next step if per-event side effects (e.g. calling an external API) appear,
  because those cannot be made idempotent by a primary key alone.
