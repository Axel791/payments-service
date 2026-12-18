from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from payments_service.modules.payments.domain.models import (
    Action,
    Kind,
    Message,
    Payment,
    PaymentData,
    Status,
)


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
    for status in [Status.FAILED, Status.SUCCEEDED]:
        processed = payment.model_copy(update={"status": status, "processed_at": now})
        assert processed.action(1) is Action.NOTIFY
        retry = processed.model_copy(update={"attempts_done": 1})
        assert retry.action(1) is Action.ALREADY_HANDLED
        assert retry.action(2) is Action.NOTIFY
        sent = retry.model_copy(update={"notified_at": now, "attempts_done": 2})
        assert sent.action(2) is Action.ALREADY_HANDLED


def test_attempt_ids_and_dead_letter() -> None:
    first = Message(payment_id=uuid4(), kind=Kind.PROCESS, attempt_no=1)
    second, wait = first.after_failure("HOOK_503")
    assert wait == 2
    third, wait = second.after_failure("HOOK_503")
    assert wait == 4
    dead, wait = third.after_failure("HOOK_TIMEOUT")
    assert wait == 0
    assert dead.attempt_no == third.attempt_no == 3
    assert dead.kind is Kind.DEAD
    assert len({m.message_id for m in [first, second, third, dead]}) == 4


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
