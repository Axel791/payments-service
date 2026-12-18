from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from payments_service.application.commands import CreatePayment
from payments_service.application.errors import (
    InvalidMessage,
    InvalidWebhook,
    PaymentNotFound,
    StorageUnavailable,
)
from payments_service.application.interfaces.gateway import Gateway
from payments_service.application.interfaces.publisher import Publisher
from payments_service.application.interfaces.repositories import (
    OutboxRepository,
    PaymentCreation,
    PaymentRepository,
)
from payments_service.application.interfaces.uow import UnitOfWork
from payments_service.application.interfaces.webhook import WebhookSender, WebhookValidator
from payments_service.application.messages import JobKind, PaymentJob
from payments_service.application.results import CreatePaymentResult
from payments_service.application.services.outbox import OutboxService
from payments_service.application.services.payment import PaymentService
from payments_service.application.services.processing import PaymentProcessingService
from payments_service.domain.payment import Payment, PaymentData
from payments_service.domain.types import Status

ORDER = PaymentData(
    amount=Decimal("14.99"),
    currency="EUR",
    description="Book",
    webhook_url="https://shop.example/notify",
)
NOW = datetime(2026, 12, 18, tzinfo=UTC)


@pytest.mark.parametrize("replayed", [True, False])
async def test_receipt_is_mapped_and_only_new_payments_commit(*, replayed: bool) -> None:
    uow = AsyncMock(spec=UnitOfWork)
    repository = AsyncMock(spec=PaymentRepository)
    policy = Mock(spec=WebhookValidator)
    creation = PaymentCreation(payment_id=uuid4(), created_at=NOW, replayed=replayed)
    repository.create.return_value = creation
    service = PaymentService(uow=uow, payments=repository, webhook_validator=policy)
    result = await service.create(CreatePayment(idempotency_key="book", data=ORDER))
    assert result == CreatePaymentResult(
        payment_id=creation.payment_id, created_at=NOW, replayed=replayed
    )
    assert result.status == "pending"
    repository.create.assert_awaited_once_with("book", ORDER)
    if replayed:
        policy.validate.assert_not_called()
        uow.commit.assert_not_awaited()
    else:
        policy.validate.assert_called_once_with(ORDER.webhook_url)
        uow.commit.assert_awaited_once_with()


async def test_invalid_destination_never_commits() -> None:
    uow = AsyncMock(spec=UnitOfWork)
    repository = AsyncMock(spec=PaymentRepository)
    policy = Mock(spec=WebhookValidator)
    policy.validate.side_effect = InvalidWebhook
    repository.create.return_value = PaymentCreation(
        payment_id=uuid4(), created_at=NOW, replayed=False
    )
    service = PaymentService(uow=uow, payments=repository, webhook_validator=policy)
    with pytest.raises(InvalidWebhook):
        await service.create(CreatePayment(idempotency_key="book", data=ORDER))
    uow.commit.assert_not_awaited()
    uow.__aexit__.assert_awaited_once()


async def test_get_exposes_only_payment_details_and_does_not_commit() -> None:
    uow = AsyncMock(spec=UnitOfWork)
    repository = AsyncMock(spec=PaymentRepository)
    policy = Mock(spec=WebhookValidator)
    payment_id = uuid4()
    payment = Payment(
        **ORDER.model_dump(),
        id=payment_id,
        idempotency_key="internal",
        created_at=NOW,
        processed_at=NOW,
        status=Status.FAILED,
        attempts_done=1,
        notified_at=NOW,
    )
    repository.get.side_effect = [None, payment]
    service = PaymentService(uow=uow, payments=repository, webhook_validator=policy)
    with pytest.raises(PaymentNotFound):
        await service.get(payment_id)
    result = await service.get(payment_id)
    assert asdict(result) == {
        **ORDER.model_dump(),
        "payment_id": payment_id,
        "status": Status.FAILED,
        "created_at": NOW,
        "processed_at": NOW,
    }
    uow.commit.assert_not_awaited()
    policy.validate.assert_not_called()


@pytest.mark.parametrize("confirmed", [True, False])
async def test_outbox_needs_confirmation_before_marking_published(*, confirmed: bool) -> None:
    uow = AsyncMock(spec=UnitOfWork)
    outbox = AsyncMock(spec=OutboxRepository)
    publisher = AsyncMock(spec=Publisher)
    job = PaymentJob(payment_id=uuid4(), attempt_no=1, kind=JobKind.PROCESS)
    outbox.due.side_effect = [None, job]
    if not confirmed:
        publisher.publish.side_effect = TimeoutError
    service = OutboxService(uow=uow, outbox=outbox, publisher=publisher)
    assert not await service.publish_one()
    publisher.publish.assert_not_awaited()
    uow.commit.assert_not_awaited()
    assert await service.publish_one()
    publisher.publish.assert_awaited_once_with(job)
    if confirmed:
        outbox.published.assert_awaited_once_with(job)
        outbox.postpone.assert_not_awaited()
    else:
        outbox.published.assert_not_awaited()
        outbox.postpone.assert_awaited_once_with(job)
    uow.commit.assert_awaited_once_with()


async def test_redelivery_after_notification_has_no_external_effects() -> None:
    payment = Payment(
        **ORDER.model_dump(),
        id=uuid4(),
        idempotency_key="order",
        created_at=NOW,
        processed_at=NOW,
        notified_at=NOW,
        attempts_done=1,
        status=Status.SUCCEEDED,
    )
    payments = AsyncMock(spec=PaymentRepository)
    payments.get_for_processing.return_value = payment
    gateway = AsyncMock(spec=Gateway)
    webhooks = AsyncMock(spec=WebhookSender)
    uow = AsyncMock(spec=UnitOfWork)
    service = PaymentProcessingService(
        uow=uow, payments=payments, gateway=gateway, webhooks=webhooks
    )
    await service.process(PaymentJob(payment_id=payment.id, attempt_no=1, kind=JobKind.PROCESS))
    gateway.process.assert_not_awaited()
    webhooks.send.assert_not_awaited()
    payments.finish.assert_not_awaited()
    uow.commit.assert_not_awaited()


@pytest.mark.parametrize("state", ["not_saved", "removed", "already_handled"])
async def test_missed_notification_update_requires_a_durable_result(state: str) -> None:
    payment = Payment(
        **ORDER.model_dump(),
        id=uuid4(),
        idempotency_key="order",
        created_at=NOW,
        processed_at=NOW,
        status=Status.SUCCEEDED,
    )
    payments = AsyncMock(spec=PaymentRepository)
    payments.get_for_processing.return_value = payment
    payments.finish.return_value = False
    winner = {
        "not_saved": payment,
        "removed": None,
        "already_handled": payment.model_copy(update={"attempts_done": 1, "notified_at": NOW}),
    }[state]
    payments.get_for_processing.side_effect = [payment, winner]
    webhooks = AsyncMock(spec=WebhookSender)
    webhooks.send.return_value = None
    service = PaymentProcessingService(
        uow=AsyncMock(spec=UnitOfWork),
        payments=payments,
        gateway=AsyncMock(spec=Gateway),
        webhooks=webhooks,
    )
    job = PaymentJob(payment_id=payment.id, attempt_no=1, kind=JobKind.PROCESS)
    if state == "already_handled":
        await service.process(job)
    elif state == "removed":
        with pytest.raises(InvalidMessage):
            await service.process(job)
    else:
        with pytest.raises(StorageUnavailable):
            await service.process(job)
    assert payments.get_for_processing.await_count == 2
    webhooks.send.assert_awaited_once_with(payment)
