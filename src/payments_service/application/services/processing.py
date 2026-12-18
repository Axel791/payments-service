import logging

from payments_service.application.errors import InvalidMessage, StorageUnavailable
from payments_service.application.interfaces.gateway import Gateway
from payments_service.application.interfaces.repositories import PaymentRepository
from payments_service.application.interfaces.uow import UnitOfWork
from payments_service.application.interfaces.webhook import WebhookSender
from payments_service.application.messages import JobKind, PaymentJob
from payments_service.application.retry import after_failure
from payments_service.domain.payment import Action, Payment
from payments_service.domain.types import Status

log = logging.getLogger(__name__)


class PaymentProcessingService:
    def __init__(
        self,
        *,
        uow: UnitOfWork,
        payments: PaymentRepository,
        gateway: Gateway,
        webhooks: WebhookSender,
    ) -> None:
        self._uow = uow
        self._payments = payments
        self._gateway = gateway
        self._webhooks = webhooks

    async def process(self, message: PaymentJob) -> None:
        if message.kind is not JobKind.PROCESS:
            raise InvalidMessage
        async with self._uow:
            payment = await self._payments.get_for_processing(message)
        if payment is None:
            raise InvalidMessage

        action = payment.action(message.attempt_no)
        if action is Action.INVALID:
            raise InvalidMessage
        if action is Action.ALREADY_HANDLED:
            return
        if action is Action.PROCESS:
            payment = await self._charge(message, payment)
            if payment is None:
                return
        try:
            reason = await self._webhooks.send(payment)
        except Exception as exc:
            log.error(
                "stage=webhook payment_id=%s attempt_no=%d error=%s",
                message.payment_id,
                message.attempt_no,
                type(exc).__name__,
            )
            reason = "HOOK_ERROR"
        saved = await self._finish(message, payment.status, reason)
        # A missed conditional write alone cannot justify acknowledging the delivery.
        if not saved and await self._reload_after_conflict(message) is not None:
            raise StorageUnavailable("Notification attempt is not recorded")

    async def _charge(self, message: PaymentJob, payment: Payment) -> Payment | None:
        try:
            decision = await self._gateway.process(
                payment_id=payment.id, amount=payment.amount, currency=payment.currency
            )
            payment.validate_decision(decision)
        except Exception as exc:
            log.error(
                "stage=gateway payment_id=%s attempt_no=%d error=%s",
                message.payment_id,
                message.attempt_no,
                type(exc).__name__,
            )
            if await self._finish(message, Status.PENDING, "GATEWAY_ERROR"):
                return None
        else:
            async with self._uow:
                updated = await self._payments.set_result(payment.id, message.attempt_no, decision)
                await self._uow.commit()
            if updated is not None:
                return updated

        # Another delivery may have stored just the gateway decision before failing.
        return await self._reload_after_conflict(message)

    async def _reload_after_conflict(self, message: PaymentJob) -> Payment | None:
        async with self._uow:
            winner = await self._payments.get_for_processing(message)
        if winner is None:
            raise InvalidMessage
        action = winner.action(message.attempt_no)
        if action is Action.ALREADY_HANDLED:
            return None
        if action is Action.INVALID:
            raise InvalidMessage
        if action is not Action.NOTIFY:
            raise StorageUnavailable("Payment state did not advance")
        return winner

    async def _finish(self, message: PaymentJob, status: Status, reason: str | None) -> bool:
        followup = after_failure(message, reason) if reason is not None else None

        async def save() -> bool:
            async with self._uow:
                advanced = await self._payments.finish(
                    message, expected_status=status, followup=followup
                )
                await self._uow.commit()
                return advanced

        try:
            saved = await save()
        except StorageUnavailable as exc:
            # Retry the conditional write once before asking the broker for redelivery.
            log.warning(
                "stage=retry_save payment_id=%s attempt_no=%d error=%s",
                message.payment_id,
                message.attempt_no,
                type(exc).__name__,
            )
            saved = await save()
        if saved:
            log.info(
                "stage=finish payment_id=%s attempt_no=%d result=%s",
                message.payment_id,
                message.attempt_no,
                reason or "DELIVERED",
            )
        return saved
