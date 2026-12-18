import asyncio
from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.modules.payments.domain.errors import IdempotencyConflict
from payments_service.modules.payments.domain.models import Kind, Message, PaymentData, Status
from payments_service.modules.payments.infrastructure.postgres.repositories import PostgresStore
from payments_service.modules.payments.infrastructure.postgres.tables import OutboxRow

type Sessions = async_sessionmaker[AsyncSession]

DATA = PaymentData(
    amount=Decimal("1490.00"),
    currency="RUB",
    description="Order 4815",
    metadata={"order": 4815, "flags": [True, False]},
    webhook_url="https://shop.example/hooks/payments",
)


async def create(sessions: Sessions, key: str = "payment") -> Message:
    async with sessions.begin() as session:
        payment, inserted = await PostgresStore(session).create(key, DATA)
        assert inserted
        return Message(payment_id=payment.id, kind=Kind.PROCESS, attempt_no=1, reason_code=None)


async def test_replay_uses_jsonb_equality(sessions: Sessions) -> None:
    first = await create(sessions)
    async with sessions.begin() as session:
        store = PostgresStore(session)
        reordered = DATA.model_copy(update={"metadata": {"flags": [True, False], "order": 4815}})
        payment, inserted = await store.create("payment", reordered)
        assert not inserted
        assert payment.id == first.payment_id

        # Python compares True equal to 1. The JSON types must remain distinct.
        changed = DATA.model_copy(update={"metadata": {"order": 4815, "flags": [1, False]}})
        with pytest.raises(IdempotencyConflict):
            await store.create("payment", changed)
        assert await session.scalar(select(func.count()).select_from(OutboxRow)) == 1


async def test_payment_and_first_message_rollback_together(sessions: Sessions) -> None:
    async with sessions() as session:
        store = PostgresStore(session)
        payment, _ = await store.create("payment", DATA)
        first = await store.due()
        assert first is not None and first.payment_id == payment.id
        await session.rollback()

    async with sessions.begin() as session:
        store = PostgresStore(session)
        assert await store.get(payment.id) is None
        assert not await store.has_message(first)


async def test_concurrent_results_and_retries_advance_only_once(sessions: Sessions) -> None:
    first = await create(sessions)
    other = await create(sessions, key="other")
    retry, delay = first.after_failure("HOOK_503")

    async def record_result(status: Status) -> bool:
        async with sessions.begin() as session:
            return await PostgresStore(session).set_result(first.payment_id, 1, status)

    async def record_failure() -> bool:
        async with sessions.begin() as session:
            return await PostgresStore(session).finish(
                first, delivered=False, pending=False, followup=retry, delay=delay
            )

    outcomes = [Status.SUCCEEDED, Status.FAILED] * 5
    results = await asyncio.gather(*(record_result(status) for status in outcomes))
    assert sum(results) == 1
    winner = outcomes[results.index(True)]
    retries = await asyncio.gather(*(record_failure() for _ in range(10)))
    assert sum(retries) == 1

    async with sessions.begin() as session:
        store = PostgresStore(session)
        assert not await store.finish(first, delivered=True, pending=False, followup=None, delay=0)
        payment = await store.get(first.payment_id)
        assert payment is not None and payment.status is winner
        assert payment.attempts_done == 1 and payment.notified_at is None
        assert await store.has_message(retry)
        assert not await store.has_message(retry.model_copy(update={"reason_code": "HOOK_500"}))
        unaffected = await store.get(other.payment_id)
        assert unaffected is not None and unaffected.status is Status.PENDING
        assert unaffected.attempts_done == 0
        assert await session.scalar(select(func.count()).select_from(OutboxRow)) == 3


async def test_failed_outbox_insert_does_not_consume_attempt(sessions: Sessions) -> None:
    first = await create(sessions)
    retry, delay = first.after_failure("GATEWAY_TIMEOUT")
    invalid = retry.model_copy(update={"reason_code": None})

    with pytest.raises(IntegrityError):
        async with sessions.begin() as session:
            await PostgresStore(session).finish(
                first, delivered=False, pending=True, followup=invalid, delay=delay
            )

    async with sessions.begin() as session:
        store = PostgresStore(session)
        payment = await store.get(first.payment_id)
        assert payment is not None and payment.attempts_done == 0
        assert await store.finish(first, delivered=False, pending=True, followup=retry, delay=delay)
        assert not await store.set_result(first.payment_id, 1, Status.FAILED)
        assert await store.set_result(first.payment_id, 2, Status.SUCCEEDED)
        assert await store.finish(retry, delivered=True, pending=False, followup=None, delay=0)
        completed = await store.get(first.payment_id)
        assert completed is not None and completed.status is Status.SUCCEEDED
        assert completed.notified_at is not None and completed.attempts_done == 2


async def test_webhook_failures_preserve_decline_and_schedule_dead_letter(
    sessions: Sessions,
) -> None:
    first = await create(sessions)
    async with sessions.begin() as session:
        store = PostgresStore(session)
        assert await store.set_result(first.payment_id, 1, Status.FAILED)
        await store.published(first)
        message = first
        for seconds in (2, 4, 0):
            followup, delay = message.after_failure("HOOK_503")
            assert await store.finish(
                message, delivered=False, pending=False, followup=followup, delay=delay
            )
            row = await session.get(
                OutboxRow, (followup.payment_id, followup.kind, followup.attempt_no)
            )
            assert row is not None
            assert row.available_at - row.created_at == timedelta(seconds=seconds)
            message = followup
        assert message.kind is Kind.DEAD and message.attempt_no == 3
        assert await store.due() == message
        payment = await store.get(first.payment_id)
        assert payment is not None and payment.status is Status.FAILED
        assert payment.attempts_done == 3 and payment.notified_at is None


async def test_publish_failure_defers_only_its_unpublished_row(sessions: Sessions) -> None:
    first = await create(sessions)
    second = await create(sessions, key="other")
    async with sessions.begin() as session:
        store = PostgresStore(session)
        assert await store.due() == first
        await store.postpone(first)
        assert await store.due() == second
        await store.published(second)
        await store.postpone(second)
        assert await store.due() is None
        first_row = await session.get(OutboxRow, (first.payment_id, first.kind, 1))
        assert first_row is not None and first_row.publish_failures == 1
        assert first_row.published_at is None
        second_row = await session.get(OutboxRow, (second.payment_id, second.kind, 1))
        assert second_row is not None and second_row.publish_failures == 0
        assert second_row.published_at is not None


async def test_attempt_must_match_the_persisted_stage(sessions: Sessions) -> None:
    first = await create(sessions)
    retry, delay = first.after_failure("GATEWAY_TIMEOUT")
    async with sessions.begin() as session:
        store = PostgresStore(session)
        assert not await store.finish(first, delivered=True, pending=False, followup=None, delay=0)
        assert await store.set_result(first.payment_id, 1, Status.SUCCEEDED)
        assert not await store.finish(
            first, delivered=False, pending=True, followup=retry, delay=delay
        )
        assert not await store.has_message(retry)
        assert await store.finish(first, delivered=True, pending=False, followup=None, delay=0)


@pytest.mark.parametrize(
    ("failures", "seconds"),
    [(0, 1), (1, 2), (2, 4), (3, 8), (4, 16), (5, 30), (100_000, 30)],
)
async def test_publish_backoff_is_bounded(sessions: Sessions, failures: int, seconds: int) -> None:
    message = await create(sessions)
    async with sessions.begin() as session:
        store = PostgresStore(session)
        await session.execute(update(OutboxRow).values(publish_failures=failures))
        await store.postpone(message)
        row = await session.get(OutboxRow, (message.payment_id, message.kind, 1))
        assert row is not None and row.publish_failures == failures + 1
        now = await session.scalar(select(func.now()))
        assert now is not None
        delay = (row.available_at - now).total_seconds()
        assert seconds <= delay <= min(seconds + 0.25, 30)
