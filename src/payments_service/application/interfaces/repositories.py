from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID

from payments_service.application.messages import PaymentJob
from payments_service.domain.payment import Payment, PaymentData
from payments_service.domain.types import Status


@dataclass(frozen=True, slots=True, kw_only=True)
class PaymentCreation:
    payment_id: UUID
    created_at: datetime
    replayed: bool


class PaymentRepository(Protocol):
    async def create(self, key: str, data: PaymentData) -> PaymentCreation:
        """Store the payment and its first outbox job atomically in the caller's transaction.

        An identical replay returns the original receipt without adding a job.
        Reusing the key with different data raises IdempotencyConflict.
        """
        ...

    async def get(self, payment_id: UUID) -> Payment | None: ...
    async def get_for_processing(self, message: PaymentJob) -> Payment | None: ...

    async def set_result(
        self, payment_id: UUID, attempt: int, status: Status
    ) -> Payment | None: ...

    async def finish(
        self,
        message: PaymentJob,
        *,
        expected_status: Status,
        followup: tuple[PaymentJob, int] | None,
    ) -> bool: ...


class OutboxRepository(Protocol):
    async def due(self) -> PaymentJob | None: ...
    async def published(self, message: PaymentJob) -> None: ...
    async def postpone(self, message: PaymentJob) -> None: ...
