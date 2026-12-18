import logging
from collections.abc import Callable

from payments_service.modules.payments.application.ports import (
    Gateway,
    PaymentRepository,
    Transaction,
    WebhookSender,
)
from payments_service.modules.payments.domain.errors import InvalidMessage
from payments_service.modules.payments.domain.models import Action, Kind, Message, Payment, Status

log = logging.getLogger(__name__)


class ProcessPayment:
    def __init__(
        self,
        transaction: Transaction,
        payments: PaymentRepository,
        gateway: Gateway,
        webhooks: WebhookSender,
        is_transient: Callable[[Exception], bool],
    ) -> None:
        self._transaction = transaction
        self._payments = payments
        self._gateway = gateway
        self._webhooks = webhooks
        self._is_transient = is_transient

    async def __call__(self, message: Message) -> None:
        if message.kind is not Kind.PROCESS:
            raise InvalidMessage
        async with self._transaction():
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
            log.error("Webhook failure id=%s error=%s", message.message_id, type(exc).__name__)
            reason = "HOOK_ERROR"
        await self._finish(message, payment.status, reason)

    async def _charge(self, message: Message, payment: Payment) -> Payment | None:
        try:
            decision = await self._gateway.process(
                payment_id=payment.id, amount=payment.amount, currency=payment.currency
            )
            if decision is Status.PENDING:
                raise ValueError("Gateway returned no decision")
        except Exception as exc:
            log.error("Gateway failure id=%s error=%s", message.message_id, type(exc).__name__)
            if await self._finish(message, Status.PENDING, "GATEWAY_ERROR"):
                return None
        else:
            async with self._transaction():
                updated = await self._payments.set_result(payment.id, message.attempt_no, decision)
            if updated is not None:
                return updated

        # Another delivery may have stored just the gateway decision before failing.
        async with self._transaction():
            winner = await self._payments.get(payment.id)
        if winner is None:
            raise InvalidMessage
        action = winner.action(message.attempt_no)
        if action is Action.ALREADY_HANDLED:
            return None
        if action is not Action.NOTIFY:
            raise RuntimeError("Payment state did not advance")
        return winner

    async def _finish(self, message: Message, status: Status, reason: str | None) -> bool:
        followup = message.after_failure(reason) if reason is not None else None

        async def save() -> bool:
            async with self._transaction():
                return await self._payments.finish(
                    message, expected_status=status, followup=followup
                )

        try:
            saved = await save()
        except Exception as exc:
            if not self._is_transient(exc):
                raise
            # Retry the conditional write once before asking the broker for redelivery.
            log.warning(
                "Retrying persistence id=%s error=%s", message.message_id, type(exc).__name__
            )
            saved = await save()
        if saved:
            log.info("Attempt completed id=%s result=%s", message.message_id, reason or "DELIVERED")
        return saved
