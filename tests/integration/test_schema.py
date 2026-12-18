from uuid import uuid4

import pytest
from sqlalchemy import insert, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.modules.payments.infrastructure.postgres.tables import (
    Base,
    OutboxRow,
    PaymentRow,
)

type Sessions = async_sessionmaker[AsyncSession]


async def test_migrated_constraint_names_match_the_models(sessions: Sessions) -> None:
    # PostgreSQL 18 also lists NOT NULL constraints, which are column flags in SQLAlchemy.
    query = text("""
        SELECT conrelid::regclass::text, conname FROM pg_constraint
        WHERE conrelid IN ('payments'::regclass, 'outbox'::regclass)
          AND contype IN ('p', 'u', 'f', 'c')
    """)
    async with sessions.begin() as session:
        actual = set((await session.execute(query)).tuples())
    expected = {
        (table, constraint.name)
        for table in ("payments", "outbox")
        for constraint in Base.metadata.tables[table].constraints
    }
    assert actual == expected
    assert all(name.startswith(("pk_", "uq_", "fk_", "ck_")) for _, name in actual)


@pytest.mark.parametrize("code", ["", "HOOK-503", "hook_503", "HOOK_503\n", "ШЛЮЗ"])
async def test_outbox_rejects_unreadable_reason_codes(sessions: Sessions, code: str) -> None:
    payment_id = uuid4()
    async with sessions.begin() as session:
        await session.execute(
            insert(PaymentRow).values(
                id=payment_id,
                idempotency_key="schema-check",
                amount=1,
                currency="RUB",
                description="Order",
                webhook_url="https://shop.example/hook",
            )
        )
        retry = insert(OutboxRow).values(
            payment_id=payment_id, kind="payment.process.v1", attempt_no=2
        )
        with pytest.raises(IntegrityError, match="ck_outbox_reason_code_format"):
            async with session.begin_nested():
                await session.execute(retry.values(reason_code=code))
        await session.execute(retry.values(reason_code="HOOK_503"))
