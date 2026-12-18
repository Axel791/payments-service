from uuid import UUID

from payments_service.application.commands import CreatePayment
from payments_service.application.errors import PaymentNotFound
from payments_service.application.interfaces.repositories import PaymentRepository
from payments_service.application.interfaces.uow import UnitOfWork
from payments_service.application.interfaces.webhook import WebhookValidator
from payments_service.application.results import CreatePaymentResult, PaymentDetailsResult


class PaymentService:
    def __init__(
        self, *, uow: UnitOfWork, payments: PaymentRepository, webhook_validator: WebhookValidator
    ) -> None:
        self._uow = uow
        self._payments = payments
        self._webhook_validator = webhook_validator

    async def create(self, command: CreatePayment) -> CreatePaymentResult:
        async with self._uow:
            creation = await self._payments.create(command.idempotency_key, command.data)
            # A policy change must not invalidate an already committed receipt.
            if not creation.replayed:
                self._webhook_validator.validate(command.data.webhook_url)
                await self._uow.commit()
            return CreatePaymentResult(
                payment_id=creation.payment_id,
                created_at=creation.created_at,
                replayed=creation.replayed,
            )

    async def get(self, payment_id: UUID) -> PaymentDetailsResult:
        async with self._uow:
            payment = await self._payments.get(payment_id)
            if payment is None:
                raise PaymentNotFound
            return PaymentDetailsResult.from_payment(payment)
