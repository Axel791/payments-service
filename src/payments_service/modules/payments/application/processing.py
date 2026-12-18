import logging

from payments_service.modules.payments.application.ports import (
    Gateway,
    Store,
    Transaction,
    Webhooks,
)
from payments_service.modules.payments.domain.errors import InvalidMessage
from payments_service.modules.payments.domain.models import Action, Kind, Message, Payment, Status

log = logging.getLogger(__name__)


class ProcessPayment:
    def __init__(
        self, transaction: Transaction, store: Store, gateway: Gateway, webhooks: Webhooks
    ) -> None:
        self._transaction = transaction
        self._store = store
        self._gateway = gateway
        self._webhooks = webhooks

    async def __call__(self, message: Message) -> None:
        async with self._transaction():
            if message.kind is not Kind.PROCESS or not await self._store.has_message(message):
                raise InvalidMessage
            payment = await self._store.get(message.payment_id)
        if payment is None:
            raise InvalidMessage

        while True:
            action = payment.action(message.attempt_no)
            if action is Action.INVALID:
                raise InvalidMessage
            if action is Action.ACK:
                return
            if action is Action.PROCESS:
                if await self._charge(message, payment):
                    return
            elif await self._notify(message, payment):
                return

            # A zero-row update may mean another worker saved only the bank decision.
            # Re-evaluate which step is still due before acknowledging this delivery.
            async with self._transaction():
                updated = await self._store.get(message.payment_id)
            if updated is None or updated == payment:
                raise RuntimeError("Payment state did not advance")
            payment = updated

    async def _charge(self, message: Message, payment: Payment) -> bool:
        try:
            decision = await self._gateway.process(
                payment_id=payment.id, amount=payment.amount, currency=payment.currency
            )
            if decision is Status.PENDING:
                raise ValueError("Gateway returned no decision")
        except Exception as exc:
            log.error("Gateway failure id=%s error=%s", message.message_id, type(exc).__name__)
            return await self._finish(message, "GATEWAY_ERROR", pending=True)
        async with self._transaction():
            await self._store.set_result(payment.id, message.attempt_no, decision)
        return False

    async def _notify(self, message: Message, payment: Payment) -> bool:
        try:
            reason = await self._webhooks.send(payment)
        except Exception as exc:
            log.error("Webhook failure id=%s error=%s", message.message_id, type(exc).__name__)
            reason = "HOOK_ERROR"
        return await self._finish(message, reason, pending=False)

    async def _finish(self, message: Message, reason: str | None, *, pending: bool) -> bool:
        followup, delay = message.after_failure(reason) if reason else (None, 0)
        async with self._transaction():
            saved = await self._store.finish(
                message, delivered=reason is None, pending=pending, followup=followup, delay=delay
            )
        if saved:
            log.info("Attempt completed id=%s result=%s", message.message_id, reason or "DELIVERED")
        return saved
