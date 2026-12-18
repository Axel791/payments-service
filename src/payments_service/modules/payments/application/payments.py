from uuid import UUID

from payments_service.modules.payments.application.ports import Store, Transaction, Webhooks
from payments_service.modules.payments.domain.errors import PaymentNotFound
from payments_service.modules.payments.domain.models import Payment, PaymentData


class Payments:
    def __init__(self, transaction: Transaction, store: Store, webhooks: Webhooks) -> None:
        self._transaction = transaction
        self._store = store
        self._webhooks = webhooks

    async def create(self, key: str, data: PaymentData) -> tuple[Payment, bool]:
        async with self._transaction():
            payment, created = await self._store.create(key, data)
            # A policy change must not invalidate an already committed receipt.
            if created:
                self._webhooks.validate(data.webhook_url)
            return payment, created

    async def get(self, payment_id: UUID) -> Payment:
        async with self._transaction():
            payment = await self._store.get(payment_id)
            if payment is None:
                raise PaymentNotFound
            return payment
