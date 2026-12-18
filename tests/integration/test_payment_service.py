from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.application.commands import CreatePayment
from payments_service.application.errors import InvalidWebhook, PaymentNotFound
from payments_service.container import ApiContainer
from payments_service.domain.payment import PaymentData
from payments_service.infrastructure.http.security import WebhookPolicy
from payments_service.infrastructure.postgres.repositories.payment import (
    SqlAlchemyPaymentRepository,
)
from payments_service.infrastructure.postgres.uow import SqlAlchemyUnitOfWork

type Sessions = async_sessionmaker[AsyncSession]

DATA = PaymentData(
    amount=Decimal("14.99"),
    currency="EUR",
    description="Order 1",
    webhook_url="https://shop.example/hook",
)


async def test_no_commit_rolls_back_both_rows_and_the_same_unit_can_be_reused(
    sessions: Sessions,
) -> None:
    async with sessions() as session:
        payments = SqlAlchemyPaymentRepository(session)
        uow = SqlAlchemyUnitOfWork(session)
        async with uow:
            first = await payments.create("order", DATA)
        assert not session.in_transaction()
        async with uow:
            assert await payments.get(first.payment_id) is None
            assert await session.scalar(text("SELECT count(*) FROM outbox")) == 0
            second = await payments.create("order", DATA)
            assert not second.replayed
            await uow.commit()
        assert not session.in_transaction()

    async with sessions() as reader:
        assert await reader.scalar(text("SELECT payment_id FROM outbox")) == second.payment_id
        assert await reader.scalar(text("SELECT id FROM payments")) == second.payment_id


async def test_webhook_rejection_rolls_back_but_policy_changes_do_not_break_replay(
    sessions: Sessions,
) -> None:
    command = CreatePayment(idempotency_key="order", data=DATA)
    allow = WebhookPolicy((DATA.webhook_url,), None)
    deny = WebhookPolicy(("https://other.example/",), None)
    allowed = ApiContainer(sessions=sessions, webhook_validator=allow)
    denied = ApiContainer(sessions=sessions, webhook_validator=deny)
    async with denied.payment_service() as service:
        with pytest.raises(InvalidWebhook):
            await service.create(command)
    async with sessions() as reader:
        assert await reader.scalar(text("SELECT count(*) FROM payments")) == 0
        assert await reader.scalar(text("SELECT count(*) FROM outbox")) == 0
    async with allowed.payment_service() as service:
        accepted = await service.create(command)
        assert accepted.replayed is False
    async with denied.payment_service() as service:
        replay = await service.create(command)
        assert replay.replayed is True
        assert replay.payment_id == accepted.payment_id
        assert replay.created_at == accepted.created_at
        with pytest.raises(PaymentNotFound):
            await service.get(uuid4())
        payment = await service.get(accepted.payment_id)
        assert payment.webhook_url == DATA.webhook_url
    async with sessions() as reader:
        assert await reader.scalar(text("SELECT count(*) FROM outbox")) == 1
