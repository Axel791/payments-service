from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.modules.payments.application.processing import ProcessPayment
from payments_service.modules.payments.domain.errors import InvalidMessage
from payments_service.modules.payments.domain.models import (
    Kind,
    Message,
    Payment,
    PaymentData,
    Status,
)
from payments_service.modules.payments.infrastructure.postgres.errors import is_transient
from payments_service.modules.payments.infrastructure.postgres.repositories import (
    SqlAlchemyPaymentRepository,
)
from payments_service.modules.payments.infrastructure.postgres.tables import OutboxRow

type Sessions = async_sessionmaker[AsyncSession]


class Gateway:
    def __init__(self, decision: Status) -> None:
        self.decision = decision
        self.calls = 0

    async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status:
        self.calls += 1
        return self.decision


class Hooks:
    def __init__(self) -> None:
        self.sent: list[Payment] = []

    async def send(self, payment: Payment) -> str | None:
        self.sent.append(payment)
        if len(self.sent) == 1:
            raise RuntimeError("unexpected callback failure")
        return None


async def first_message(sessions: Sessions) -> Message:
    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        payment, _ = await payments.create(
            "one",
            PaymentData(
                amount=Decimal("8.50"),
                currency="RUB",
                description="Order 1",
                webhook_url="https://shop.example/paid",
            ),
        )
        return Message(payment_id=payment.id, kind=Kind.PROCESS, attempt_no=1)


@pytest.mark.parametrize("decision", [Status.SUCCEEDED, Status.FAILED])
async def test_retry_resumes_notification_without_repeating_gateway(
    sessions: Sessions, decision: Status
) -> None:
    first = await first_message(sessions)
    hooks = Hooks()
    gateway = Gateway(decision)
    async with sessions() as session:
        payments = SqlAlchemyPaymentRepository(session)
        process = ProcessPayment(session.begin, payments, gateway, hooks, is_transient)
        with pytest.raises(InvalidMessage):
            await process(first.after_failure("FAKE")[0])
        await process(first)
        await process(first)
        async with session.begin():
            reason = await session.scalar(text("SELECT reason_code FROM outbox WHERE attempt_no=2"))
        second, _ = first.after_failure(reason)
        await process(second)
        await process(second)
        async with session.begin():
            result = await payments.get(first.payment_id)
        assert result and result.status == decision
        assert result.notified_at and result.attempts_done == 2
        assert gateway.calls == 1
        assert len(hooks.sent) == 2
        assert hooks.sent[0].processed_at == hooks.sent[1].processed_at


async def test_crash_after_result_before_webhook(sessions: Sessions) -> None:
    first = await first_message(sessions)
    async with sessions.begin() as session:
        await SqlAlchemyPaymentRepository(session).set_result(first.payment_id, 1, Status.FAILED)
    gateway, hooks = Gateway(Status.SUCCEEDED), Hooks()
    async with sessions() as session:
        await ProcessPayment(
            session.begin, SqlAlchemyPaymentRepository(session), gateway, hooks, is_transient
        )(first)
    assert gateway.calls == 0
    assert len(hooks.sent) == 1
    assert hooks.sent[0].status == Status.FAILED


@pytest.mark.parametrize("last_decision", [Status.PENDING, Status.SUCCEEDED])
async def test_gateway_and_webhook_share_three_attempts(
    sessions: Sessions, last_decision: Status
) -> None:
    class UnavailableGateway(Gateway):
        async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status:
            self.calls += 1
            if self.calls < 3 or self.decision == Status.PENDING:
                raise TimeoutError
            return self.decision

    message = await first_message(sessions)
    gateway = UnavailableGateway(last_decision)
    hooks = Hooks()
    async with sessions() as session:
        payments = SqlAlchemyPaymentRepository(session)
        process = ProcessPayment(session.begin, payments, gateway, hooks, is_transient)
        for _ in range(2):
            await process(message)
            message, _ = message.after_failure("GATEWAY_ERROR")
        await process(message)
        await process(message)
        reason = "GATEWAY_ERROR" if last_decision == Status.PENDING else "HOOK_ERROR"
        dead, _ = message.after_failure(reason)
        async with session.begin():
            payment = await payments.get(message.payment_id)
            row = await session.get(OutboxRow, (dead.payment_id, dead.kind, dead.attempt_no))
            assert row and row.reason_code == reason
            assert await session.scalar(text("SELECT count(*) FROM outbox")) == 4
    assert gateway.calls == 3
    assert payment and payment.status == last_decision and payment.attempts_done == 3
    assert payment.notified_at is None
    assert len(hooks.sent) == (0 if last_decision == Status.PENDING else 1)


@pytest.mark.parametrize(("reason", "timeouts"), [(None, 1), ("HOOK_503", 1), (None, 2)])
async def test_lock_timeout_retries_only_saving_the_webhook_result(
    sessions: Sessions,
    reason: str | None,
    timeouts: int,
) -> None:
    class Shop(Hooks):
        async def send(self, payment: Payment) -> str | None:
            self.sent.append(payment)
            return reason

    message = await first_message(sessions)
    async with sessions.begin() as session:
        await SqlAlchemyPaymentRepository(session).set_result(
            message.payment_id, 1, Status.SUCCEEDED
        )
    shop = Shop()
    gateway = Gateway(Status.FAILED)
    async with sessions() as blocker, sessions() as session:
        await blocker.execute(
            text("SELECT id FROM payments WHERE id=:id FOR UPDATE"), {"id": message.payment_id}
        )
        errors: list[DBAPIError] = []

        @asynccontextmanager
        async def transaction() -> AsyncIterator[None]:
            try:
                async with session.begin():
                    await session.execute(text("SET LOCAL lock_timeout='50ms'"))
                    yield
            except DBAPIError as exc:
                errors.append(exc)
                if len(errors) == timeouts:
                    await blocker.rollback()
                raise

        payments = SqlAlchemyPaymentRepository(session)
        process = ProcessPayment(transaction, payments, gateway, shop, is_transient)
        if timeouts == 2:
            with pytest.raises(DBAPIError):
                await process(message)
        else:
            await process(message)
        assert len(errors) == timeouts
        assert len(shop.sent) == 1 and gateway.calls == 0
        async with session.begin():
            saved = await payments.get(message.payment_id)
            assert saved and saved.status == Status.SUCCEEDED
            if timeouts == 2:
                assert saved.attempts_done == 0 and saved.notified_at is None
                return
            assert saved.attempts_done == 1
            assert (saved.notified_at is not None) == (reason is None)
            if reason:
                retry, _ = message.after_failure(reason)
                assert await payments.get_for_processing(retry) == saved
            assert await session.scalar(text("SELECT count(*) FROM outbox")) == (2 if reason else 1)


@pytest.mark.parametrize("gateway_timeout", [False, True])
async def test_lost_gateway_race_notifies_the_persisted_decision(
    sessions: Sessions, gateway_timeout: bool
) -> None:
    message = await first_message(sessions)

    class RacingGateway(Gateway):
        async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status:
            self.calls += 1
            async with sessions.begin() as winner:
                await SqlAlchemyPaymentRepository(winner).set_result(payment_id, 1, Status.FAILED)
            if gateway_timeout:
                raise TimeoutError
            return self.decision

    hooks = Hooks()
    gateway = RacingGateway(Status.SUCCEEDED)
    async with sessions() as session:
        payments = SqlAlchemyPaymentRepository(session)
        await ProcessPayment(session.begin, payments, gateway, hooks, is_transient)(message)
    assert gateway.calls == 1
    assert len(hooks.sent) == 1 and hooks.sent[0].status == Status.FAILED
