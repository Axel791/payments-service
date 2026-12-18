from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from payments_service.domain.errors import InvalidDecision
from payments_service.domain.payment import Action, Payment, PaymentData
from payments_service.domain.types import Status


def test_completion_and_notification_are_separate() -> None:
    now = datetime.now(UTC)
    payment = Payment(
        id=uuid4(),
        idempotency_key="order1",
        amount=Decimal("10"),
        currency="RUB",
        description="book",
        metadata={},
        webhook_url="https://example.org/pay",
        created_at=now,
    )
    assert str(payment.amount) == "10.00"
    assert payment.action(1) is Action.PROCESS
    assert payment.action(2) is Action.INVALID
    with pytest.raises(InvalidDecision):
        payment.validate_decision(Status.PENDING)
    for status in [Status.FAILED, Status.SUCCEEDED]:
        payment.validate_decision(status)
        processed = payment.model_copy(update={"status": status, "processed_at": now})
        with pytest.raises(InvalidDecision):
            processed.validate_decision(status)
        assert processed.action(1) is Action.NOTIFY
        retry = processed.model_copy(update={"attempts_done": 1})
        assert retry.action(1) is Action.ALREADY_HANDLED
        assert retry.action(2) is Action.NOTIFY
        sent = retry.model_copy(update={"notified_at": now, "attempts_done": 2})
        assert sent.action(2) is Action.ALREADY_HANDLED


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
