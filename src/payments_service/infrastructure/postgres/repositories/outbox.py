from sqlalchemy import ColumnElement, and_, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.application.messages import PaymentJob
from payments_service.infrastructure.postgres.tables import JOB_KIND, STORED_KIND, OutboxRow


def matches_job(message: PaymentJob) -> ColumnElement[bool]:
    return and_(
        OutboxRow.payment_id == message.payment_id,
        OutboxRow.kind == STORED_KIND[message.kind],
        OutboxRow.attempt_no == message.attempt_no,
        OutboxRow.reason_code == message.reason_code,
    )


def _due() -> ColumnElement[bool]:
    return and_(OutboxRow.published_at.is_(None), OutboxRow.available_at <= func.now())


class SqlAlchemyOutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def due(self) -> PaymentJob | None:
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
        if row is None:
            return None
        return PaymentJob(
            payment_id=row["payment_id"],
            kind=JOB_KIND[row["kind"]],
            attempt_no=row["attempt_no"],
            reason_code=row["reason_code"],
        )

    async def published(self, message: PaymentJob) -> None:
        statement = (
            update(OutboxRow).where(matches_job(message), _due()).values(published_at=func.now())
        )
        await self._session.execute(statement)

    async def postpone(self, message: PaymentJob) -> None:
        # Clamp the exponent before computing the delay, even during a prolonged outage.
        next_due = text(
            "now() + interval '1 second' * "
            "least(30, power(2, least(publish_failures, 5)) + random() / 4)"
        )
        statement = (
            update(OutboxRow)
            .where(matches_job(message), _due())
            .values(publish_failures=OutboxRow.publish_failures + 1, available_at=next_due)
        )
        await self._session.execute(statement)
