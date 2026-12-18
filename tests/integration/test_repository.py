import asyncio
from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.application.errors import IdempotencyConflict
from payments_service.application.messages import JobKind, PaymentJob
from payments_service.application.retry import after_failure
from payments_service.domain.payment import Payment, PaymentData
from payments_service.domain.types import Status
from payments_service.infrastructure.postgres.repositories.outbox import SqlAlchemyOutboxRepository
from payments_service.infrastructure.postgres.repositories.payment import (
    SqlAlchemyPaymentRepository,
)
from payments_service.infrastructure.postgres.tables import STORED_KIND, OutboxRow

type Sessions = async_sessionmaker[AsyncSession]

DATA = PaymentData(
    amount=Decimal("1490.00"),
    currency="RUB",
    description="Order 4815",
    metadata={"order": 4815, "flags": [True, False]},
    webhook_url="https://shop.example/hooks/payments",
)


async def create(sessions: Sessions, key: str = "payment") -> PaymentJob:
    async with sessions.begin() as session:
        creation = await SqlAlchemyPaymentRepository(session).create(key, DATA)
        assert not creation.replayed
        return PaymentJob(
            payment_id=creation.payment_id, kind=JobKind.PROCESS, attempt_no=1, reason_code=None
        )


async def test_replay_uses_jsonb_equality(sessions: Sessions) -> None:
    first = await create(sessions)
    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        reordered = DATA.model_copy(update={"metadata": {"flags": [True, False], "order": 4815}})
        creation = await payments.create("payment", reordered)
        assert creation.replayed
        assert creation.payment_id == first.payment_id

        # Python compares True equal to 1. The JSON types must remain distinct.
        changed = DATA.model_copy(update={"metadata": {"order": 4815, "flags": [1, False]}})
        with pytest.raises(IdempotencyConflict):
            await payments.create("payment", changed)
        assert await session.scalar(select(func.count()).select_from(OutboxRow)) == 1


async def test_payment_and_first_message_rollback_together(sessions: Sessions) -> None:
    async with sessions() as session:
        payments = SqlAlchemyPaymentRepository(session)
        creation = await payments.create("payment", DATA)
        first = await SqlAlchemyOutboxRepository(session).due()
        assert first is not None and first.payment_id == creation.payment_id
        await session.rollback()

    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        assert await payments.get(creation.payment_id) is None
        assert await session.scalar(select(func.count()).select_from(OutboxRow)) == 0


async def test_concurrent_results_and_retries_advance_only_once(sessions: Sessions) -> None:
    first = await create(sessions)
    other = await create(sessions, key="other")
    retry, delay = after_failure(first, "HOOK_503")

    async def record_result(status: Status) -> Payment | None:
        async with sessions.begin() as session:
            return await SqlAlchemyPaymentRepository(session).set_result(
                first.payment_id, 1, status
            )

    async def record_failure() -> bool:
        async with sessions.begin() as session:
            return await SqlAlchemyPaymentRepository(session).finish(
                first, expected_status=winner, followup=(retry, delay)
            )

    outcomes = [Status.SUCCEEDED, Status.FAILED] * 5
    results = await asyncio.gather(*(record_result(status) for status in outcomes))
    winners = [
        (status, result)
        for status, result in zip(outcomes, results, strict=True)
        if result is not None
    ]
    assert len(winners) == 1
    winner, returned = winners[0]
    assert returned.id == first.payment_id and returned.status is winner
    assert returned.processed_at is not None
    retries = await asyncio.gather(*(record_failure() for _ in range(10)))
    assert sum(retries) == 1

    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        assert not await payments.finish(first, expected_status=winner, followup=None)
        payment = await payments.get(first.payment_id)
        assert (
            payment and payment.status is winner and payment.processed_at == returned.processed_at
        )
        assert payment.attempts_done == 1 and payment.notified_at is None
        assert await payments.get_for_processing(retry) == payment
        assert (
            await payments.get_for_processing(retry.model_copy(update={"reason_code": "HOOK_500"}))
            is None
        )
        unaffected = await payments.get(other.payment_id)
        assert unaffected is not None and unaffected.status is Status.PENDING
        assert unaffected.attempts_done == 0
        assert await session.scalar(select(func.count()).select_from(OutboxRow)) == 3


async def test_failed_outbox_insert_does_not_consume_attempt(sessions: Sessions) -> None:
    first = await create(sessions)
    retry, delay = after_failure(first, "GATEWAY_TIMEOUT")
    invalid = retry.model_copy(update={"reason_code": None})

    with pytest.raises(IntegrityError):
        async with sessions.begin() as session:
            await SqlAlchemyPaymentRepository(session).finish(
                first, expected_status=Status.PENDING, followup=(invalid, delay)
            )

    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        payment = await payments.get(first.payment_id)
        assert payment is not None and payment.attempts_done == 0
        assert await payments.finish(first, expected_status=Status.PENDING, followup=(retry, delay))
        assert await payments.set_result(first.payment_id, 1, Status.FAILED) is None
        assert await payments.set_result(first.payment_id, 2, Status.SUCCEEDED)
        assert await payments.finish(retry, expected_status=Status.SUCCEEDED, followup=None)
        completed = await payments.get(first.payment_id)
        assert completed is not None and completed.status is Status.SUCCEEDED
        assert completed.notified_at is not None and completed.attempts_done == 2


async def test_webhook_failures_preserve_decline_and_schedule_dead_letter(
    sessions: Sessions,
) -> None:
    first = await create(sessions)
    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        assert await payments.set_result(first.payment_id, 1, Status.FAILED)
        outbox = SqlAlchemyOutboxRepository(session)
        await outbox.published(first)
        message = first
        for seconds in (2, 4, 0):
            followup, delay = after_failure(message, "HOOK_503")
            assert await payments.finish(
                message, expected_status=Status.FAILED, followup=(followup, delay)
            )
            row = await session.get(
                OutboxRow, (followup.payment_id, STORED_KIND[followup.kind], followup.attempt_no)
            )
            assert row is not None
            assert row.available_at - row.created_at == timedelta(seconds=seconds)
            message = followup
        assert message.kind is JobKind.DEAD and message.attempt_no == 3
        assert await outbox.due() == message
        payment = await payments.get(first.payment_id)
        assert payment is not None and payment.status is Status.FAILED
        assert payment.attempts_done == 3 and payment.notified_at is None


async def test_publish_failure_defers_only_its_unpublished_row(sessions: Sessions) -> None:
    first = await create(sessions)
    second = await create(sessions, key="other")
    async with sessions.begin() as session:
        outbox = SqlAlchemyOutboxRepository(session)
        assert await outbox.due() == first
        await outbox.postpone(first)
        assert await outbox.due() == second
        await outbox.published(second)
        await outbox.postpone(second)
        assert await outbox.due() is None
        first_row = await session.get(OutboxRow, (first.payment_id, STORED_KIND[first.kind], 1))
        assert first_row is not None and first_row.publish_failures == 1
        assert first_row.published_at is None
        second_row = await session.get(OutboxRow, (second.payment_id, STORED_KIND[second.kind], 1))
        assert second_row is not None and second_row.publish_failures == 0
        assert second_row.published_at is not None


async def test_attempt_must_match_the_persisted_stage(sessions: Sessions) -> None:
    first = await create(sessions)
    retry, delay = after_failure(first, "GATEWAY_TIMEOUT")
    async with sessions.begin() as session:
        payments = SqlAlchemyPaymentRepository(session)
        assert not await payments.finish(first, expected_status=Status.SUCCEEDED, followup=None)
        assert await payments.set_result(first.payment_id, 1, Status.SUCCEEDED)
        assert not await payments.finish(
            first, expected_status=Status.PENDING, followup=(retry, delay)
        )
        assert await payments.get_for_processing(retry) is None
        assert await payments.finish(first, expected_status=Status.SUCCEEDED, followup=None)


@pytest.mark.parametrize(
    ("failures", "seconds"),
    [(0, 1), (1, 2), (2, 4), (3, 8), (4, 16), (5, 30), (100_000, 30)],
)
async def test_publish_backoff_is_bounded(sessions: Sessions, failures: int, seconds: int) -> None:
    message = await create(sessions)
    async with sessions.begin() as session:
        outbox = SqlAlchemyOutboxRepository(session)
        await session.execute(update(OutboxRow).values(publish_failures=failures))
        await outbox.postpone(message)
        row = await session.get(OutboxRow, (message.payment_id, STORED_KIND[message.kind], 1))
        assert row is not None and row.publish_failures == failures + 1
        now = await session.scalar(select(func.now()))
        assert now is not None
        delay = (row.available_at - now).total_seconds()
        assert seconds <= delay <= min(seconds + 0.25, 30)
