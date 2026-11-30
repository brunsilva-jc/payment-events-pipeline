"""Prometheus metrics.

Labels are low-cardinality on purpose: never label by event id or merchant id.
"""

from prometheus_client import Counter, Gauge, Histogram

EVENTS = Counter(
    "payments_events_total",
    "Messages consumed, by final outcome",
    ["outcome"],  # processed | duplicate | dead_lettered
)
PROCESSING_SECONDS = Histogram(
    "payments_processing_seconds",
    "Time to handle one message (validation + persistence)",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
RETRIES = Counter("payments_retries_total", "Retries after a transient failure")
REDELIVERIES = Counter(
    "payments_redeliveries_total", "Messages sent back for redelivery (offset not committed)"
)
DEAD_LETTERS = Counter("payments_dead_letters_total", "Messages sent to the DLQ", ["reason"])
AMOUNT = Counter(
    "payments_amount_total", "Sum of stored payment amounts (BRL)", ["method", "status"]
)
CONSUMER_LAG = Gauge(
    "payments_consumer_lag", "Messages not yet consumed (high watermark - position)", ["partition"]
)

LAG_REFRESH_FAILURES = Counter(
    "payments_lag_refresh_failures_total",
    "Lag measurements that failed (broker slow or unavailable); consumption goes on",
)
