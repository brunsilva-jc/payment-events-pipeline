"""M1 lab: a compacted topic keeps only the latest value per key.

Topic `lab.merchants.status`: the current status of each merchant (active, blocked, ...).
We write 20 merchants x 50 status changes in rounds (so the log has several segments),
then a tombstone (value = null) for merchant-020, and wait for the log cleaner.

Expected: from 1,000 records + 1 tombstone, a consumer reading from the start sees about
20 records (one per merchant, the latest one); merchant-020 disappears once the tombstone
itself is removed (after delete.retention.ms).

Run (local stack, `docker compose up -d kafka`):
    uv run python labs/m1_compaction.py
"""

import random
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:29092"
TOPIC = "lab.merchants.status"
MERCHANTS = [f"merchant-{i:03d}" for i in range(1, 21)]
STATUSES = ["active", "under_review", "blocked", "active", "active"]
ROUNDS, PER_ROUND = 10, 5  # 10 rounds x 5 changes x 20 merchants = 1,000 records


def create_topic(admin: AdminClient) -> None:
    admin.delete_topics([TOPIC])
    time.sleep(2)
    topic = NewTopic(
        TOPIC,
        num_partitions=1,
        replication_factor=1,
        config={
            "cleanup.policy": "compact",
            # Lab-only settings, so compaction happens in seconds instead of hours:
            # roll a new segment every second (the active segment is never compacted)
            "segment.ms": "1000",
            "min.cleanable.dirty.ratio": "0.01",  # clean as soon as 1% of the log is "dirty"
            "delete.retention.ms": "5000",  # keep tombstones only 5 s after cleaning
            "min.compaction.lag.ms": "0",
        },
    )
    admin.create_topics([topic])[TOPIC].result()


def read_all() -> list[tuple[str, str | None, int]]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"lab-{time.time()}",
            "enable.auto.commit": False,
        }
    )
    low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=5)
    consumer.assign([TopicPartition(TOPIC, 0, low)])
    records = []
    while len(records) < 10_000:
        msg = consumer.poll(1.0)
        if msg is None:
            break
        if msg.error():
            continue
        value = msg.value().decode() if msg.value() is not None else None
        records.append((msg.key().decode(), value, msg.offset()))
        if msg.offset() >= high - 1:
            break
    consumer.close()
    return records


def main() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    create_topic(admin)
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})

    latest: dict[str, str] = {}
    for _round in range(ROUNDS):
        for _ in range(PER_ROUND):
            for m in MERCHANTS:
                status = random.choice(STATUSES)
                latest[m] = status
                producer.produce(TOPIC, key=m, value=status)
        producer.flush()
        time.sleep(1.2)  # > segment.ms → next round lands in a new segment
    producer.produce(TOPIC, key="merchant-020", value=None)  # tombstone: "delete this key"
    producer.flush()
    # The active segment is never cleaned: one more record after segment.ms rolls it.
    time.sleep(1.2)
    producer.produce(TOPIC, key="merchant-001", value=latest["merchant-001"])
    producer.flush()

    before = read_all()
    print(f"before cleaning: {len(before)} records")

    for waited in range(0, 121, 10):
        time.sleep(10)
        now = read_all()
        print(f"  +{waited + 10:>3}s: {len(now)} records")
        if len(now) <= len(MERCHANTS) + 2:
            break

    after = read_all()
    by_key: dict[str, list[tuple[str | None, int]]] = {}
    for key, value, offset in after:
        by_key.setdefault(key, []).append((value, offset))
    wrong = [k for k, vs in by_key.items() if k != "merchant-020" and vs[-1][0] != latest[k]]
    print(f"after cleaning: {len(after)} records, {len(by_key)} keys")
    print(f"  latest value preserved for every key: {not wrong}")
    print(f"  merchant-020 (tombstoned): {by_key.get('merchant-020', 'gone')}")
    print(f"  offsets kept (gaps = removed records): {[o for _, _, o in after][:8]} ...")


if __name__ == "__main__":
    main()
