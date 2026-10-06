"""Business handling of one message, independent of Kafka (unit-testable with fakes)."""

import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from loguru import logger
from pydantic import ValidationError

from payments_pipeline import metrics
from payments_pipeline.errors import PermanentError, RetryLater, TransientError
from payments_pipeline.models import PaymentEvent


class Outcome(StrEnum):
    PROCESSED = "processed"
    DUPLICATE = "duplicate"
    DEAD_LETTERED = "dead_lettered"


@dataclass(frozen=True)
class Source:
    """Where the message came from — travels to the DLQ so it can be traced and replayed."""

    topic: str
    partition: int
    offset: int
    key: bytes | None = None


class PaymentRepository(Protocol):
    def save(self, event: PaymentEvent) -> bool:
        """Persist the event. Returns False if it was already stored (idempotency)."""
        ...


class DeadLetterPublisher(Protocol):
    def publish(self, raw: bytes, source: Source, reason: str, error: str) -> None:
        """Durably publish to the DLQ, or raise RetryLater."""
        ...


class EventProcessor:
    def __init__(
        self,
        repository: PaymentRepository,
        dead_letters: DeadLetterPublisher,
        max_retries: int = 3,
        backoff_seconds: float = 0.5,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._repository = repository
        self._dead_letters = dead_letters
        self._max_retries = max_retries
        self._backoff = backoff_seconds
        self._sleep = sleep

    def handle(self, raw: bytes, source: Source) -> Outcome:
        log = logger.bind(topic=source.topic, partition=source.partition, offset=source.offset)

        try:
            event = PaymentEvent.model_validate_json(raw)
        except ValidationError as exc:
            return self._dead_letter(raw, source, "invalid_payload", exc)

        log = log.bind(event_id=str(event.event_id))
        try:
            inserted = self._save_with_retry(event)
        except PermanentError as exc:
            return self._dead_letter(raw, source, "rejected_by_database", exc)

        if not inserted:
            log.info("duplicate event ignored")
            return Outcome.DUPLICATE

        metrics.AMOUNT.labels(event.method.value, event.status.value).inc(float(event.amount))
        log.info("payment stored")
        return Outcome.PROCESSED

    def _save_with_retry(self, event: PaymentEvent) -> bool:
        for attempt in range(1, self._max_retries + 1):
            try:
                return self._repository.save(event)
            except TransientError as exc:
                if attempt == self._max_retries:
                    raise RetryLater(f"gave up after {attempt} attempts: {exc}") from exc
                delay = self._backoff * 2 ** (attempt - 1)
                metrics.RETRIES.inc()
                logger.warning("transient failure, retrying", attempt=attempt, delay=delay)
                self._sleep(delay)
        raise AssertionError("unreachable")  # max_retries >= 1

    def _dead_letter(self, raw: bytes, source: Source, reason: str, exc: Exception) -> Outcome:
        self._dead_letters.publish(raw, source, reason, str(exc))
        metrics.DEAD_LETTERS.labels(reason).inc()
        logger.warning(
            "message sent to DLQ", reason=reason, partition=source.partition, offset=source.offset
        )
        return Outcome.DEAD_LETTERED
