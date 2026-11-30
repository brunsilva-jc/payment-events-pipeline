"""Kafka poll loop: delivery semantics, redelivery, lag metrics and graceful shutdown."""

import contextlib
import signal
import time
from types import FrameType

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition
from loguru import logger

from payments_pipeline import metrics
from payments_pipeline.errors import RetryLater
from payments_pipeline.processor import EventProcessor, Source

LAG_REFRESH_SECONDS = 5.0
REDELIVERY_PAUSE_SECONDS = 5.0


class PaymentConsumer:
    def __init__(self, consumer: Consumer, processor: EventProcessor, topic: str) -> None:
        self._consumer = consumer
        self._processor = processor
        self._topic = topic
        self._running = True
        self._last_lag_refresh = 0.0

    def stop(self, signum: int | None = None, _frame: FrameType | None = None) -> None:
        # Kubernetes sends SIGTERM before killing the pod: finish the current
        # message, commit, leave the group cleanly (fast rebalance for the others).
        logger.info("shutdown requested", signal=signum)
        self._running = False

    def run(self) -> None:
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        self._consumer.subscribe(
            [self._topic], on_assign=self._on_assign, on_revoke=self._on_revoke
        )
        logger.info("consumer started", topic=self._topic)
        try:
            while self._running:
                msg = self._consumer.poll(1.0)
                self._refresh_lag()
                if msg is None:
                    continue
                if msg.error():
                    self._log_error(msg)
                    continue
                self._handle(msg)
        finally:
            self._consumer.close()
            logger.info("consumer closed")

    def _handle(self, msg: Message) -> None:
        topic, partition, offset = msg.topic(), msg.partition(), msg.offset()
        assert topic is not None and partition is not None and offset is not None
        source = Source(topic, partition, offset, msg.key())
        try:
            with metrics.PROCESSING_SECONDS.time():
                # A tombstone (None value) is not a valid payment → it ends up in the DLQ.
                outcome = self._processor.handle(msg.value() or b"", source)
        except RetryLater as exc:
            # Do not commit. Rewind the partition to this message and back off,
            # so it is redelivered once the dependency recovers.
            metrics.REDELIVERIES.inc()
            logger.error(
                "will redeliver", partition=source.partition, offset=source.offset, error=str(exc)
            )
            self._consumer.seek(TopicPartition(source.topic, source.partition, source.offset))
            time.sleep(REDELIVERY_PAUSE_SECONDS)
            return

        metrics.EVENTS.labels(outcome.value).inc()
        # Synchronous per-message commit: simplest correct choice.
        # Throughput upgrade: commit in batches / asynchronously (see README).
        self._consumer.commit(message=msg, asynchronous=False)

    def _refresh_lag(self) -> None:
        now = time.monotonic()
        if now - self._last_lag_refresh < LAG_REFRESH_SECONDS:
            return
        self._last_lag_refresh = now
        try:
            self._measure_lag()
        except KafkaException as exc:
            # The lag is a metric. A slow or warming-up broker must cost one stale data
            # point, never the consumer itself (this used to crash it at boot).
            metrics.LAG_REFRESH_FAILURES.inc()
            logger.warning("lag refresh failed", error=str(exc))

    def _measure_lag(self) -> None:
        assignment = self._consumer.assignment()
        if not assignment:
            return
        # Position is invalid right after an assignment or a seek; the committed offset
        # is then the best estimate of where consumption will resume.
        committed = {tp.partition: tp.offset for tp in self._consumer.committed(assignment, 5.0)}
        for tp in self._consumer.position(assignment):
            position = tp.offset if tp.offset >= 0 else committed.get(tp.partition, -1)
            if position < 0:
                continue  # nothing consumed or committed yet: unknown, don't report a guess
            _low, high = self._consumer.get_watermark_offsets(tp, timeout=1.0, cached=False)
            metrics.CONSUMER_LAG.labels(str(tp.partition)).set(max(high - position, 0))

    def _on_assign(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        logger.info("partitions assigned", partitions=[p.partition for p in partitions])

    def _on_revoke(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Every handled message is already committed, so nothing is pending here.
        logger.info("partitions revoked", partitions=[p.partition for p in partitions])
        for p in partitions:
            with contextlib.suppress(KeyError):  # lag may not have been measured yet
                metrics.CONSUMER_LAG.remove(str(p.partition))

    @staticmethod
    def _log_error(msg: Message) -> None:
        err = msg.error()
        if err is None or err.code() == KafkaError._PARTITION_EOF:
            return
        logger.error("kafka error", error=str(err), fatal=err.fatal())
