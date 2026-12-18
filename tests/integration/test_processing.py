from decimal import Decimal
from types import TracebackType
from typing import Self
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.application.errors import InvalidMessage, StorageUnavailable
from payments_service.application.messages import JobKind, PaymentJob
from payments_service.application.retry import after_failure
from payments_service.application.services.processing import PaymentProcessingService
from payments_service.domain.payment import Payment, PaymentData
from payments_service.domain.types import Status
from payments_service.infrastructure.postgres.repositories.payment import (
    SqlAlchemyPaymentRepository,
)
from payments_service.infrastructure.postgres.tables import STORED_KIND, OutboxRow
from payments_service.infrastructure.postgres.uow import SqlAlchemyUnitOfWork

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


async def first_message(sessions: Sessions) -> PaymentJob:
    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        creation = await payments.create(
            "one",
            PaymentData(
                amount=Decimal("8.50"),
                currency="RUB",
                description="Order 1",
                webhook_url="https://shop.example/paid",
            ),
        )
        return PaymentJob(payment_id=creation.payment_id, kind=JobKind.PROCESS, attempt_no=1)


@pytest.mark.parametrize("decision", [Status.SUCCEEDED, Status.FAILED])
async def test_retry_resumes_notification_without_repeating_gateway(
    sessions: Sessions, decision: Status
) -> None:
    first = await first_message(sessions)
    hooks = Hooks()
    gateway = Gateway(decision)
    async with sessions() as session:
        payments = SqlAlchemyPaymentRepository(session)
        service = PaymentProcessingService(
            uow=SqlAlchemyUnitOfWork(session), payments=payments, gateway=gateway, webhooks=hooks
        )
        with pytest.raises(InvalidMessage):
            await service.process(after_failure(first, "FAKE")[0])
        await service.process(first)
        await service.process(first)
        async with session.begin():
            reason = await session.scalar(text("SELECT reason_code FROM outbox WHERE attempt_no=2"))
        second, _ = after_failure(first, reason)
        await service.process(second)
        await service.process(second)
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
        await PaymentProcessingService(
            uow=SqlAlchemyUnitOfWork(session),
            payments=SqlAlchemyPaymentRepository(session),
            gateway=gateway,
            webhooks=hooks,
        ).process(first)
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
        service = PaymentProcessingService(
            uow=SqlAlchemyUnitOfWork(session), payments=payments, gateway=gateway, webhooks=hooks
        )
        for _ in range(2):
            await service.process(message)
            message, _ = after_failure(message, "GATEWAY_ERROR")
        await service.process(message)
        await service.process(message)
        reason = "GATEWAY_ERROR" if last_decision == Status.PENDING else "HOOK_ERROR"
        dead, _ = after_failure(message, reason)
        async with session.begin():
            payment = await payments.get(message.payment_id)
            row = await session.get(
                OutboxRow, (dead.payment_id, STORED_KIND[dead.kind], dead.attempt_no)
            )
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

        class LockTestUnitOfWork(SqlAlchemyUnitOfWork):
            async def __aenter__(self) -> Self:
                await super().__aenter__()
                await session.execute(text("SET LOCAL lock_timeout='50ms'"))
                return self

            async def __aexit__(
                self,
                exc_type: type[BaseException] | None,
                exc: BaseException | None,
                tb: TracebackType | None,
            ) -> None:
                if isinstance(exc, DBAPIError):
                    errors.append(exc)
                    if len(errors) == timeouts:
                        await blocker.rollback()
                await super().__aexit__(exc_type, exc, tb)

        payments = SqlAlchemyPaymentRepository(session)
        service = PaymentProcessingService(
            uow=LockTestUnitOfWork(session), payments=payments, gateway=gateway, webhooks=shop
        )
        if timeouts == 2:
            with pytest.raises(StorageUnavailable):
                await service.process(message)
        else:
            await service.process(message)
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
                retry, _ = after_failure(message, reason)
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
        await PaymentProcessingService(
            uow=SqlAlchemyUnitOfWork(session), payments=payments, gateway=gateway, webhooks=hooks
        ).process(message)
    assert gateway.calls == 1
    assert len(hooks.sent) == 1 and hooks.sent[0].status == Status.FAILED


async def test_external_calls_do_not_hold_database_transactions(sessions: Sessions) -> None:
    message = await first_message(sessions)
    active: list[tuple[str, bool]] = []

    class CheckedGateway(Gateway):
        async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status:
            active.append(("gateway", session.in_transaction()))
            return self.decision

    class CheckedShop:
        async def send(self, payment: Payment) -> str | None:
            active.append(("webhook", session.in_transaction()))
            async with sessions() as observer:
                decision = await SqlAlchemyPaymentRepository(observer).get(payment.id)
                active.append(
                    ("decision missing", decision is None or decision.status != payment.status)
                )
            return None

    async with sessions() as session:
        processor = PaymentProcessingService(
            uow=SqlAlchemyUnitOfWork(session),
            payments=SqlAlchemyPaymentRepository(session),
            gateway=CheckedGateway(Status.SUCCEEDED),
            webhooks=CheckedShop(),
        )
        await processor.process(message)
        assert not session.in_transaction()
    assert active == [("gateway", False), ("webhook", False), ("decision missing", False)]


@pytest.mark.parametrize("deleted", [True, False])
async def test_concurrent_write_during_notification_is_checked_before_ack(
    sessions: Sessions, *, deleted: bool
) -> None:
    job = await first_message(sessions)

    class RacingShop:
        calls = 0

        async def send(self, payment: Payment) -> str | None:
            self.calls += 1
            async with sessions.begin() as other:
                if deleted:
                    await other.execute(
                        text("DELETE FROM outbox WHERE payment_id=:id"), {"id": payment.id}
                    )
                    await other.execute(
                        text("DELETE FROM payments WHERE id=:id"), {"id": payment.id}
                    )
                else:
                    assert await SqlAlchemyPaymentRepository(other).finish(
                        job, expected_status=payment.status, followup=None
                    )
            return "HOOK_503"

    shop = RacingShop()
    gateway = Gateway(Status.SUCCEEDED)
    async with sessions() as session:
        service = PaymentProcessingService(
            uow=SqlAlchemyUnitOfWork(session),
            payments=SqlAlchemyPaymentRepository(session),
            gateway=gateway,
            webhooks=shop,
        )
        if deleted:
            with pytest.raises(InvalidMessage):
                await service.process(job)
        else:
            await service.process(job)
            async with sessions() as reader:
                payment = await SqlAlchemyPaymentRepository(reader).get(job.payment_id)
                assert payment and payment.attempts_done == 1 and payment.notified_at
                assert await reader.scalar(text("SELECT count(*) FROM outbox")) == 1
    assert shop.calls == gateway.calls == 1
