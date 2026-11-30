# 2026-11-30: the lag metric crashed the consumer at boot

**Found on the first production deploy, not planned.** Seed for an article.

## What happened
On the first `up` on the VPS, both consumers restarted (2 and 1 times) in their first minute.
Logs: `KafkaException: KafkaError{code=_TIMED_OUT,...,str="Failed to get watermark offsets"}`.

## Why
Every 5 s the poll loop refreshes the lag gauge with `get_watermark_offsets(timeout=1.0)`.
Right after boot the broker is still loading partitions and the call times out. The exception
was not caught, so it escaped `run()` and killed the process. Docker restarted it, which hid
the problem locally, where the broker was already warm.

The bug is not the timeout, it is the coupling: **an observability side path could take down the
data path.** Consumption was healthy; only the measurement failed.

## Fix (commit on `fix/lag-nao-derruba-consumidor`)
- `_refresh_lag` catches `KafkaException`, logs a warning and counts it in
  `payments_lag_refresh_failures_total`. The lag gauge keeps its last value for one cycle.
- Regression test: a fake consumer whose watermark query times out; `_refresh_lag()` must not raise.

## Result
After the fix (90c1e1f), Kafka restarted and consumers recreated on the VPS: 0 consumer restarts in the
following 90 s, 445 stored payments = 445 distinct `event_id`s.

## Takeaways
- Metrics, logs and traces are best effort. Wrap them so they can fail alone.
- `restart: unless-stopped` turns crashes into noise. Alert on restart count, not only on "is it up".
- The failure counter is itself a signal: many lag failures = the broker is in trouble.
