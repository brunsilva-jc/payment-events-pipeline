"""M1 experiment: Kafka orders messages per partition, so the key decides what stays in order.

Each event carries a per-merchant sequence number (1, 2, 3...). We produce the same stream with
three key strategies into fresh 3-partition topics and read each topic back with one consumer:

  merchant   key = merchant_id  (what the pipeline does)
  event_id   key = a random UUID per event (a common mistake: "spreads load better")
  none       no key (librdkafka spreads keyless messages across partitions)

An event is "out of order" when its sequence is lower than one already seen for that merchant,
e.g. "refunded" processed before "approved".

Run (local stack, `docker compose up -d kafka`):
    uv run python labs/m1_ordering.py
"""

import json
import random
import statistics
import time
import uuid
from collections import Counter, defaultdict

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:29092"
PARTITIONS = 3
EVENTS = 20_000
RATE = 2_000  # events/s: a steady stream, so keyless batches alternate partitions over time
MERCHANTS = [f"merchant-{i:03d}" for i in range(1, 21)]
RUNS = 3  # repeat each strategy; report mean and spread


def fresh_topic(admin: AdminClient, name: str) -> None:
    admin.delete_topics([name])
    time.sleep(2)
    admin.create_topics([NewTopic(name, PARTITIONS, 1)])[name].result()


def produce(topic: str, strategy: str) -> None:
    producer = Producer(
        {"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "linger.ms": 5}
    )
    seq: Counter[str] = Counter()
    start = time.perf_counter()
    for i in range(EVENTS):
        merchant = random.choice(MERCHANTS)
        seq[merchant] += 1
        value = json.dumps({"merchant_id": merchant, "seq": seq[merchant]}).encode()
        key = {"merchant": merchant.encode(), "event_id": uuid.uuid4().bytes, "none": None}[
            strategy
        ]
        producer.produce(topic, key=key, value=value)
        producer.poll(0)
        # pace the stream at RATE events/s
        delay = (i + 1) / RATE - (time.perf_counter() - start)
        if delay > 0:
            time.sleep(delay)
    producer.flush(30)


def consume(topic: str) -> tuple[list[dict], Counter[int]]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"lab-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    consumer.assign([TopicPartition(topic, p, 0) for p in range(PARTITIONS)])
    events, per_partition, idle = [], Counter(), 0
    while len(events) < EVENTS and idle < 10:
        msg = consumer.poll(1.0)
        if msg is None:
            idle += 1
            continue
        if msg.error():
            continue
        events.append(json.loads(msg.value()))
        per_partition[msg.partition()] += 1
    consumer.close()
    return events, per_partition


def out_of_order(events: list[dict]) -> tuple[int, int]:
    highest: dict[str, int] = defaultdict(int)
    late, merchants_hit = 0, set()
    for e in events:
        if e["seq"] < highest[e["merchant_id"]]:
            late += 1
            merchants_hit.add(e["merchant_id"])
        highest[e["merchant_id"]] = max(highest[e["merchant_id"]], e["seq"])
    return late, len(merchants_hit)


def main() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    print(
        f"{EVENTS} events, {len(MERCHANTS)} merchants, {PARTITIONS} partitions, "
        f"{RATE} ev/s, {RUNS} runs each\n"
    )
    print(
        f"{'strategy':<10} {'out of order':>14} {'merchants hit':>14}   partition split (last run)"
    )
    for strategy in ("merchant", "event_id", "none"):
        shares, hits = [], []
        for _ in range(RUNS):
            topic = f"lab.ordering.{strategy}"
            fresh_topic(admin, topic)
            produce(topic, strategy)
            events, split = consume(topic)
            late, merchants_hit = out_of_order(events)
            shares.append(100 * late / len(events))
            hits.append(merchants_hit)
        dist = " / ".join(f"{100 * split[p] / sum(split.values()):.0f}%" for p in range(PARTITIONS))
        spread = f"±{statistics.pstdev(shares):.1f}" if RUNS > 1 else ""
        print(
            f"{strategy:<10} {statistics.mean(shares):>9.1f}% {spread:<4} "
            f"{max(hits):>10}/20   {dist}"
        )


if __name__ == "__main__":
    main()
