from uuid import UUID

from payments_service.modules.payments.application.ports import (
    PaymentRepository,
    Transaction,
    WebhookValidator,
)
from payments_service.modules.payments.domain.errors import PaymentNotFound
from payments_service.modules.payments.domain.models import Payment, PaymentData


class Payments:
    def __init__(
        self,
        transaction: Transaction,
        payments: PaymentRepository,
        webhook_policy: WebhookValidator,
    ) -> None:
        self._transaction = transaction
        self._payments = payments
        self._webhook_policy = webhook_policy

    async def create(self, key: str, data: PaymentData) -> tuple[Payment, bool]:
        async with self._transaction():
            payment, created = await self._payments.create(key, data)
            # A policy change must not invalidate an already committed receipt.
            if created:
                self._webhook_policy.validate(data.webhook_url)
            return payment, created

    async def get(self, payment_id: UUID) -> Payment:
        async with self._transaction():
            payment = await self._payments.get(payment_id)
            if payment is None:
                raise PaymentNotFound
            return payment
