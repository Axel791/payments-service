from datetime import timedelta
from uuid import UUID

from sqlalchemy import ColumnElement, and_, func, literal, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.modules.payments.domain.errors import IdempotencyConflict
from payments_service.modules.payments.domain.models import (
    Kind,
    Message,
    Payment,
    PaymentData,
    Status,
)
from payments_service.modules.payments.infrastructure.postgres.tables import OutboxRow, PaymentRow


def _matches(message: Message) -> ColumnElement[bool]:
    return and_(
        OutboxRow.payment_id == message.payment_id,
        OutboxRow.kind == message.kind,
        OutboxRow.attempt_no == message.attempt_no,
        OutboxRow.reason_code == message.reason_code,
    )


def _due() -> ColumnElement[bool]:
    return and_(OutboxRow.published_at.is_(None), OutboxRow.available_at <= func.now())


class SqlAlchemyPaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(self, key: str, data: PaymentData) -> tuple[Payment, bool]:
        created = (
            insert(PaymentRow)
            .values(
                id=func.gen_random_uuid(),
                idempotency_key=key,
                amount=data.amount,
                currency=data.currency,
                description=data.description,
                metadata_=data.metadata,
                webhook_url=data.webhook_url,
            )
            .on_conflict_do_nothing(index_elements=[PaymentRow.idempotency_key])
            .returning(PaymentRow.__table__)
            .cte("created")
        )
        first = (
            insert(OutboxRow)
            .from_select(
                ["payment_id", "kind", "attempt_no"],
                select(created.c.id, literal(Kind.PROCESS.value), literal(1)),
            )
            .cte("first_message")
        )
        result = await self._session.execute(select(created).add_cte(first))
        row = result.mappings().one_or_none()
        if row is not None:
            return Payment.model_validate(row), True

        # A concurrent winner may not be visible in the INSERT's READ COMMITTED snapshot.
        replay = select(PaymentRow.__table__).where(
            PaymentRow.idempotency_key == key,
            PaymentRow.amount == data.amount,
            PaymentRow.currency == data.currency,
            PaymentRow.description == data.description,
            PaymentRow.metadata_ == data.metadata,
            PaymentRow.webhook_url == data.webhook_url,
        )
        row = (await self._session.execute(replay)).mappings().one_or_none()
        if row is None:
            raise IdempotencyConflict()
        return Payment.model_validate(row), False

    async def get(self, payment_id: UUID) -> Payment | None:
        query = select(PaymentRow.__table__).where(PaymentRow.id == payment_id)
        row = (await self._session.execute(query)).mappings().one_or_none()
        return Payment.model_validate(row) if row is not None else None

    async def get_for_processing(self, message: Message) -> Payment | None:
        query = (
            select(PaymentRow.__table__)
            .join(OutboxRow.__table__, OutboxRow.payment_id == PaymentRow.id)
            .where(_matches(message))
        )
        row = (await self._session.execute(query)).mappings().one_or_none()
        return Payment.model_validate(row) if row is not None else None

    async def set_result(self, payment_id: UUID, attempt: int, status: Status) -> Payment | None:
        statement = (
            update(PaymentRow)
            .where(
                PaymentRow.id == payment_id,
                PaymentRow.status == Status.PENDING,
                PaymentRow.attempts_done == attempt - 1,
            )
            .values(status=status, processed_at=func.now())
            .returning(PaymentRow.__table__)
        )
        row = (await self._session.execute(statement)).mappings().one_or_none()
        return Payment.model_validate(row) if row is not None else None

    async def finish(
        self,
        message: Message,
        *,
        expected_status: Status,
        followup: tuple[Message, int] | None,
    ) -> bool:
        advance = (
            update(PaymentRow)
            .where(
                PaymentRow.id == message.payment_id,
                PaymentRow.attempts_done == message.attempt_no - 1,
                PaymentRow.notified_at.is_(None),
                PaymentRow.status == expected_status,
            )
            .values(
                attempts_done=message.attempt_no,
                notified_at=func.now() if followup is None else None,
            )
            .returning(PaymentRow.id)
        )
        if followup is None:
            return await self._session.scalar(advance) is not None

        next_message, delay = followup
        advanced = advance.cte("advanced")
        schedule = (
            insert(OutboxRow)
            .from_select(
                ["payment_id", "kind", "attempt_no", "reason_code", "available_at"],
                select(
                    advanced.c.id,
                    literal(next_message.kind.value),
                    literal(next_message.attempt_no),
                    literal(next_message.reason_code),
                    func.now() + timedelta(seconds=delay),
                ),
            )
            .returning(OutboxRow.payment_id)
        )
        return await self._session.scalar(schedule) is not None


class SqlAlchemyOutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def due(self) -> Message | None:
        query = (
            select(
                OutboxRow.payment_id, OutboxRow.kind, OutboxRow.attempt_no, OutboxRow.reason_code
            )
            .where(_due())
            .order_by(
                OutboxRow.available_at, OutboxRow.payment_id, OutboxRow.kind, OutboxRow.attempt_no
            )
            .limit(1)
        )
        row = (await self._session.execute(query)).mappings().one_or_none()
        return Message.model_validate(row) if row is not None else None

    async def published(self, message: Message) -> None:
        statement = (
            update(OutboxRow).where(_matches(message), _due()).values(published_at=func.now())
        )
        await self._session.execute(statement)

    async def postpone(self, message: Message) -> None:
        # Clamp the exponent before computing the delay, even during a prolonged outage.
        next_due = text(
            "now() + interval '1 second' * "
            "least(30, power(2, least(publish_failures, 5)) + random() / 4)"
        )
        statement = (
            update(OutboxRow)
            .where(_matches(message), _due())
            .values(publish_failures=OutboxRow.publish_failures + 1, available_at=next_due)
        )
        await self._session.execute(statement)
