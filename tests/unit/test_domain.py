from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from payments_service.domain.errors import InvalidDecision
from payments_service.domain.payment import Action, Payment, PaymentData
from payments_service.domain.types import Status

NOW = datetime(2026, 12, 18, tzinfo=UTC)
TICK = timedelta(microseconds=1)


def _payment(
    *,
    status: Status = Status.PENDING,
    processed_at: datetime | None = None,
    notified_at: datetime | None = None,
    attempts_done: int = 0,
) -> Payment:
    return Payment(
        id=uuid4(),
        idempotency_key="order1",
        amount=Decimal("10"),
        currency="RUB",
        description="book",
        metadata={},
        webhook_url="https://example.org/pay",
        created_at=NOW,
        status=status,
        processed_at=processed_at,
        notified_at=notified_at,
        attempts_done=attempts_done,
    )


def test_completion_and_notification_are_separate() -> None:
    payment = _payment()
    assert str(payment.amount) == "10.00"
    assert payment.action(1) is Action.PROCESS
    assert payment.action(2) is Action.INVALID
    with pytest.raises(InvalidDecision):
        payment.validate_decision(Status.PENDING)
    for status in [Status.FAILED, Status.SUCCEEDED]:
        payment.validate_decision(status)
        processed = _payment(status=status, processed_at=NOW)
        with pytest.raises(InvalidDecision):
            processed.validate_decision(status)
        assert processed.action(1) is Action.NOTIFY
        retry = _payment(status=status, processed_at=NOW, attempts_done=1)
        assert retry.action(1) is Action.ALREADY_HANDLED
        assert retry.action(2) is Action.NOTIFY
        sent = _payment(status=status, processed_at=NOW, notified_at=NOW, attempts_done=2)
        assert sent.action(2) is Action.ALREADY_HANDLED


def test_processing_cannot_precede_creation() -> None:
    with pytest.raises(ValidationError):
        _payment(status=Status.FAILED, processed_at=NOW - TICK)


def test_notification_cannot_precede_processing() -> None:
    with pytest.raises(ValidationError):
        _payment(status=Status.SUCCEEDED, processed_at=NOW + TICK, notified_at=NOW, attempts_done=1)


def test_completed_attempts_cannot_exceed_the_limit() -> None:
    with pytest.raises(ValidationError):
        _payment(attempts_done=4)


def test_exhausted_payment_cannot_start_another_attempt() -> None:
    payment = _payment(attempts_done=3)
    assert payment.action(3) is Action.ALREADY_HANDLED
    assert payment.action(4) is Action.INVALID


@pytest.mark.parametrize("bad", ["0", "-1", "1.999", "NaN", "10000000000000000"])
def test_invalid_amount(bad: str) -> None:
    with pytest.raises(ValidationError):
        PaymentData(
            amount=Decimal(bad),
            currency="RUB",
            description="book",
            metadata={},
            webhook_url="https://example.org/pay",
        )
