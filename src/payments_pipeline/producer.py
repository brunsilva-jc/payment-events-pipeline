"""Fake payment event generator, with knobs to exercise duplicates and poison messages."""

import itertools
import random
import time
from collections import deque
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from confluent_kafka import Producer
from loguru import logger

from payments_pipeline.models import PaymentEvent, PaymentMethod, PaymentStatus

MERCHANTS = [f"merchant-{i:03d}" for i in range(1, 21)]


def fake_event() -> PaymentEvent:
    return PaymentEvent(
        event_id=uuid4(),
        merchant_id=random.choice(MERCHANTS),
        amount=Decimal(random.randint(100, 500_000)) / 100,
        method=random.choice(list(PaymentMethod)),
        status=random.choices(list(PaymentStatus), weights=[85, 12, 3])[0],
        occurred_at=datetime.now(UTC),
    )


def produce_events(
    producer: Producer,
    topic: str,
    count: int,
    per_second: float,
    duplicate_rate: float,
    poison_rate: float,
) -> None:
    """Publish `count` events, or run until stopped when `count` is 0 (live demo traffic)."""
    # Bounded: a producer running for weeks must not keep every event it ever sent.
    sent: deque[PaymentEvent] = deque(maxlen=1_000)
    produced = 0
    for i in range(count) if count > 0 else itertools.count():
        roll = random.random()
        if roll < poison_rate:
            key, value = b"poison", b'{"event_id": "not-a-uuid", "amount": -1}'
        elif roll < poison_rate + duplicate_rate and sent:
            event = random.choice(sent)  # same event_id → consumer must store it once
            key, value = event.merchant_id.encode(), event.model_dump_json().encode()
        else:
            event = fake_event()
            sent.append(event)
            # Key = merchant: all events of a merchant go to the same partition, in order.
            key, value = event.merchant_id.encode(), event.model_dump_json().encode()

        producer.produce(topic, key=key, value=value)
        producer.poll(0)
        produced += 1
        if per_second > 0:
            time.sleep(1 / per_second)
        if (i + 1) % (100 if count > 0 else 5_000) == 0:
            logger.info("produced", count=i + 1)

    remaining = producer.flush(30)
    logger.info("done", produced=produced, undelivered=remaining)
