from typing import Any, cast

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from payments_pipeline import metrics
from payments_pipeline.consumer import PaymentConsumer
from payments_pipeline.processor import EventProcessor


class BrokerWarmingUp:
    """Consumer whose watermark query times out, like a broker that is still starting."""

    def assignment(self) -> list[TopicPartition]:
        return [TopicPartition("payments.events", 0)]

    def committed(self, partitions: list[TopicPartition], timeout: float) -> list[TopicPartition]:
        return [TopicPartition("payments.events", 0, 10)]

    def position(self, partitions: list[TopicPartition]) -> list[TopicPartition]:
        return [TopicPartition("payments.events", 0, 12)]

    def get_watermark_offsets(self, *_: Any, **__: Any) -> tuple[int, int]:
        raise KafkaException(KafkaError(KafkaError._TIMED_OUT, "Failed to get watermark offsets"))


def test_lag_failure_does_not_stop_the_consumer() -> None:
    before = metrics.LAG_REFRESH_FAILURES._value.get()
    consumer = PaymentConsumer(
        cast(Consumer, BrokerWarmingUp()), cast(EventProcessor, object()), "payments.events"
    )

    consumer._refresh_lag()  # must not raise

    assert metrics.LAG_REFRESH_FAILURES._value.get() == before + 1
