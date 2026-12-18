from datetime import timedelta
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import func, literal, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.application.errors import IdempotencyConflict, InvalidMessage
from payments_service.application.interfaces.repositories import PaymentCreation
from payments_service.application.messages import JobKind, PaymentJob
from payments_service.domain.payment import Payment, PaymentData
from payments_service.domain.types import Status
from payments_service.infrastructure.postgres.repositories.outbox import matches_job
from payments_service.infrastructure.postgres.tables import STORED_KIND, OutboxRow, PaymentRow


class SqlAlchemyPaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(self, key: str, data: PaymentData) -> PaymentCreation:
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
            .returning(PaymentRow.id, PaymentRow.created_at)
            .cte("created")
        )
        first = (
            insert(OutboxRow)
            .from_select(
                ["payment_id", "kind", "attempt_no"],
                select(created.c.id, literal(STORED_KIND[JobKind.PROCESS]), literal(1)),
            )
            .cte("first_message")
        )
        result = await self._session.execute(select(created).add_cte(first))
        row = result.mappings().one_or_none()
        if row is not None:
            return PaymentCreation(
                payment_id=row["id"], created_at=row["created_at"], replayed=False
            )

        # A concurrent winner may not be visible in the INSERT's READ COMMITTED snapshot.
        replay = select(PaymentRow.id, PaymentRow.created_at).where(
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
        return PaymentCreation(payment_id=row["id"], created_at=row["created_at"], replayed=True)

    async def get(self, payment_id: UUID) -> Payment | None:
        query = select(PaymentRow.__table__).where(PaymentRow.id == payment_id)
        row = (await self._session.execute(query)).mappings().one_or_none()
        return Payment.model_validate(row) if row is not None else None

    async def get_for_processing(self, message: PaymentJob) -> Payment | None:
        query = (
            select(PaymentRow.__table__)
            .join(OutboxRow.__table__, OutboxRow.payment_id == PaymentRow.id)
            .where(matches_job(message))
        )
        row = (await self._session.execute(query)).mappings().one_or_none()
        try:
            return Payment.model_validate(row) if row is not None else None
        except ValidationError as exc:
            # Redelivery cannot repair a broken record. Quarantine this job only.
            raise InvalidMessage from exc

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
        message: PaymentJob,
        *,
        expected_status: Status,
        followup: tuple[PaymentJob, int] | None,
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
                    literal(STORED_KIND[next_message.kind]),
                    literal(next_message.attempt_no),
                    literal(next_message.reason_code),
                    func.now() + timedelta(seconds=delay),
                ),
            )
            .returning(OutboxRow.payment_id)
        )
        return await self._session.scalar(schedule) is not None
