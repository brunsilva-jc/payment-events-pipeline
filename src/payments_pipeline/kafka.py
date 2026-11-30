"""Thin adapters around confluent-kafka (librdkafka)."""

from typing import Any

from confluent_kafka import KafkaError, KafkaException, Message, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from loguru import logger

from payments_pipeline.config import Settings
from payments_pipeline.errors import RetryLater
from payments_pipeline.processor import Source


def producer_config(settings: Settings) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        # Idempotent producer: acks=all + broker-side dedup of producer retries.
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
    }


def consumer_config(settings: Settings, group_id: str | None = None) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": group_id or settings.consumer_group,
        # We commit only after the message is stored or dead-lettered → at-least-once.
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # Cooperative rebalancing: partitions not being moved keep consuming.
        "partition.assignment.strategy": "cooperative-sticky",
    }


def create_topics(settings: Settings) -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})

    def retention(ms: int | None) -> dict[str, str]:
        return {"retention.ms": str(ms)} if ms else {}

    topics = [
        NewTopic(
            settings.topic_payments,
            settings.topic_partitions,
            1,
            config=retention(settings.topic_retention_ms),
        ),
        NewTopic(settings.topic_dlq, 1, 1, config=retention(settings.dlq_retention_ms)),
    ]
    for name, future in admin.create_topics(topics).items():
        try:
            future.result()
            logger.info("topic created", topic=name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            logger.info("topic already exists", topic=name)


class KafkaDeadLetterPublisher:
    """Publishes the original bytes + diagnostic headers, and waits for the broker ack.

    The source offset is committed only after this returns, so a crash in between
    redelivers the message instead of losing it.
    """

    def __init__(self, producer: Producer, topic: str, timeout_seconds: float = 10.0) -> None:
        self._producer = producer
        self._topic = topic
        self._timeout = timeout_seconds

    def publish(self, raw: bytes, source: Source, reason: str, error: str) -> None:
        result: dict[str, KafkaError | None] = {}

        def on_delivery(err: KafkaError | None, _msg: Message) -> None:
            result["err"] = err

        self._producer.produce(
            self._topic,
            value=raw,
            key=source.key,
            headers={
                "dlq.reason": reason,
                "dlq.error": error[:1000],
                "dlq.source.topic": source.topic,
                "dlq.source.partition": str(source.partition),
                "dlq.source.offset": str(source.offset),
            },
            on_delivery=on_delivery,
        )
        self._producer.flush(self._timeout)
        if "err" not in result or result["err"] is not None:
            raise RetryLater(f"DLQ publish failed: {result.get('err', 'timeout')}")
