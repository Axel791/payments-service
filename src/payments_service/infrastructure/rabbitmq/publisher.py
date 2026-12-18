import asyncio
import logging
from time import monotonic

from faststream.rabbit import RabbitBroker, RabbitQueue
from pamqp.commands import Basic

from payments_service.application.messages import JobKind, PaymentJob
from payments_service.infrastructure.rabbitmq.schemas import PaymentEnvelope, QuarantineNotice
from payments_service.infrastructure.rabbitmq.topology import DEAD, EXCHANGE, NEW

log = logging.getLogger(__name__)


class RabbitPublisher:
    def __init__(self, broker: RabbitBroker) -> None:
        self._broker = broker

    async def publish(self, message: PaymentJob) -> None:
        envelope = PaymentEnvelope.from_job(message)
        started = monotonic()
        try:
            await self._send(
                envelope.model_dump(mode="json"),
                NEW if message.kind is JobKind.PROCESS else DEAD,
                envelope.message_id,
                str(message.payment_id),
            )
        except Exception as exc:
            log.warning(
                "stage=publish payment_id=%s message_id=%s attempt_no=%d elapsed_ms=%.0f error=%s",
                message.payment_id,
                envelope.message_id,
                message.attempt_no,
                (monotonic() - started) * 1000,
                type(exc).__name__,
            )
            raise
        log.info(
            "stage=publish payment_id=%s message_id=%s attempt_no=%d elapsed_ms=%.0f result=ACK",
            message.payment_id,
            envelope.message_id,
            message.attempt_no,
            (monotonic() - started) * 1000,
        )

    async def quarantine(self, notice: QuarantineNotice) -> None:
        # Do not reflect arbitrary incoming bytes or headers into the dead letter queue.
        await self._send(
            notice.model_dump(mode="json", exclude_none=True),
            DEAD,
            notice.digest,
            str(notice.payment_id) if notice.payment_id else notice.digest,
        )

    async def _send(
        self, body: dict[str, object], queue: RabbitQueue, message_id: str, correlation_id: str
    ) -> None:
        async with asyncio.timeout(5):
            confirmation = await self._broker.publish(
                body,
                exchange=EXCHANGE,
                routing_key=queue.routing(),
                mandatory=True,
                persist=True,
                timeout=5,
                message_id=message_id,
                correlation_id=correlation_id,
            )
        if not isinstance(confirmation, Basic.Ack):
            raise RuntimeError("Broker did not confirm publication")
