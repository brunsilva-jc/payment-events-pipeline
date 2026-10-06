import json
from uuid import uuid4

import pytest

from payments_pipeline.errors import PermanentError, RetryLater, TransientError
from payments_pipeline.models import PaymentEvent
from payments_pipeline.processor import EventProcessor, Outcome, Source

SOURCE = Source(topic="payments.events", partition=0, offset=42, key=b"merchant-001")


def valid_payload(event_id: str | None = None) -> bytes:
    return json.dumps(
        {
            "event_id": event_id or str(uuid4()),
            "merchant_id": "merchant-001",
            "amount": "150.90",
            "method": "pix",
            "status": "approved",
            "occurred_at": "2026-10-05T12:00:00Z",
        }
    ).encode()


class FakeRepository:
    def __init__(self, failures: list[Exception] | None = None) -> None:
        self.stored: dict[str, PaymentEvent] = {}
        self.failures = list(failures or [])
        self.calls = 0

    def save(self, event: PaymentEvent) -> bool:
        self.calls += 1
        if self.failures:
            raise self.failures.pop(0)
        key = str(event.event_id)
        if key in self.stored:
            return False
        self.stored[key] = event
        return True


class FakeDeadLetters:
    def __init__(self) -> None:
        self.published: list[tuple[bytes, Source, str]] = []

    def publish(self, raw: bytes, source: Source, reason: str, error: str) -> None:
        self.published.append((raw, source, reason))


def make(repo: FakeRepository, dlq: FakeDeadLetters, max_retries: int = 3):
    sleeps: list[float] = []
    processor = EventProcessor(repo, dlq, max_retries, backoff_seconds=0.5, sleep=sleeps.append)
    return processor, sleeps


def test_valid_event_is_stored() -> None:
    repo, dlq = FakeRepository(), FakeDeadLetters()
    processor, _ = make(repo, dlq)

    assert processor.handle(valid_payload(), SOURCE) is Outcome.PROCESSED
    assert len(repo.stored) == 1
    assert dlq.published == []


def test_redelivered_event_is_stored_once() -> None:
    repo, dlq = FakeRepository(), FakeDeadLetters()
    processor, _ = make(repo, dlq)
    payload = valid_payload()

    assert processor.handle(payload, SOURCE) is Outcome.PROCESSED
    assert processor.handle(payload, SOURCE) is Outcome.DUPLICATE
    assert len(repo.stored) == 1


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        b'{"event_id": "not-a-uuid"}',
        valid_payload().replace(b'"150.90"', b'"-1"'),
    ],
)
def test_invalid_payload_goes_to_dlq_without_touching_db(raw: bytes) -> None:
    repo, dlq = FakeRepository(), FakeDeadLetters()
    processor, _ = make(repo, dlq)

    assert processor.handle(raw, SOURCE) is Outcome.DEAD_LETTERED
    assert repo.calls == 0
    assert dlq.published == [(raw, SOURCE, "invalid_payload")]


def test_transient_failure_is_retried_with_exponential_backoff() -> None:
    repo = FakeRepository(failures=[TransientError("db down"), TransientError("db down")])
    dlq = FakeDeadLetters()
    processor, sleeps = make(repo, dlq)

    assert processor.handle(valid_payload(), SOURCE) is Outcome.PROCESSED
    assert sleeps == [0.5, 1.0]
    assert repo.calls == 3


def test_exhausted_retries_ask_for_redelivery_not_dlq() -> None:
    repo = FakeRepository(failures=[TransientError("db down")] * 3)
    dlq = FakeDeadLetters()
    processor, _ = make(repo, dlq)

    with pytest.raises(RetryLater):
        processor.handle(valid_payload(), SOURCE)
    assert dlq.published == []


def test_permanent_database_error_goes_to_dlq() -> None:
    repo = FakeRepository(failures=[PermanentError("numeric field overflow")])
    dlq = FakeDeadLetters()
    processor, sleeps = make(repo, dlq)

    assert processor.handle(valid_payload(), SOURCE) is Outcome.DEAD_LETTERED
    assert dlq.published[0][2] == "rejected_by_database"
    assert sleeps == []
