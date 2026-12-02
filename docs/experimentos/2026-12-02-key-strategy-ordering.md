# 2026-12-02: the message key decides what stays in order

Study module M1 (the distributed log). Script: [`labs/m1_ordering.py`](../../labs/m1_ordering.py).

## Hypothesis
Kafka guarantees order only within a partition. Keying by merchant gives **0** out-of-order events
per merchant; keying by `event_id` or sending no key gives a large share (> 20 %), because a consumer
interleaves partitions.

## Setup
Local stack (`apache/kafka:3.9.1`, KRaft, 1 broker), confluent-kafka 2.15.1. Fresh 3-partition topic
per run. 20,000 events, 20 merchants, 2,000 events/s, idempotent producer, `linger.ms=5`. Each event
carries a per-merchant sequence number. One consumer reads the whole topic from offset 0. An event is
out of order when its sequence is lower than one already seen for the same merchant. 3 runs per strategy.

## Result
| Key | Out of order | Merchants hit | Partition split |
|---|---|---|---|
| `merchant_id` | **0.0 %** ±0.0 | 0/20 | 30 / 35 / 35 % |
| random `event_id` | 66.2 % ±0.3 | 20/20 | 34 / 33 / 33 % |
| none | 67.7 % ±0.3 | 20/20 | 32 / 36 / 32 % |

## Why
- Same key → same partition (murmur2 hash mod partitions) → one ordered log per merchant.
- The consumer read a backlog, one partition at a time, in large fetches. A merchant's events were
  spread over 3 partitions, so the ones in the 2nd and 3rd partition read arrive "late":
  about **(P − 1) / P = 2/3** of them. Measured 66–68 %.
- This is the worst case: **catch-up mode**, which is exactly what happens after a consumer outage
  or a DLQ replay. A consumer tailing live traffic interleaves more finely, so the share is lower,
  but still not zero.
- The price of keying by merchant is balance: 20 keys do not hash evenly (30/35/35 %). One huge
  merchant would become a hot partition.

## Conclusion
Keep `key = merchant_id` (already in `producer.py`). Ordering is a property of the key design, not of
Kafka as a whole. Next questions: what happens to order when a producer retries (M2: idempotence and
`max.in.flight`), and when partitions move between consumers (M3: rebalance)?
