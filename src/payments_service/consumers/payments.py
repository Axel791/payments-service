import asyncio
import hashlib
import logging
from collections.abc import Awaitable, Callable
from time import monotonic

from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.annotations import RabbitMessage

from payments_service.application.errors import InvalidMessage, RejectedData
from payments_service.application.messages import PaymentJob
from payments_service.infrastructure.rabbitmq.schemas import PaymentEnvelope, QuarantineNotice

log = logging.getLogger(__name__)


def _body(message: RabbitMessage) -> bytes:
    # Decode inside the handler so malformed JSON also gets an explicit ACK or NACK.
    return bytes(message.body)


def subscribe(
    broker: RabbitBroker,
    queue: RabbitQueue,
    exchange: RabbitExchange,
    process: Callable[[PaymentJob], Awaitable[None]],
    quarantine: Callable[[QuarantineNotice], Awaitable[None]],
) -> None:
    # One active subscriber, prefetch=1. Slow down consecutive infrastructure failures.
    retry_delay = 1

    async def dispatch(body: bytes, msg: RabbitMessage) -> None:
        started = monotonic()
        raw = msg.raw_message
        command = None
        try:
            command = PaymentEnvelope.decode_job(
                body, message_id=raw.message_id, correlation_id=raw.correlation_id
            )
            await process(command)
        except (InvalidMessage, RejectedData) as exc:
            notice = QuarantineNotice(
                reason_code="PAYMENT_DATA_ERROR"
                if isinstance(exc, RejectedData)
                else "INVALID_MESSAGE",
                digest=hashlib.sha256(body).hexdigest(),
                payment_id=command.payment_id if command else None,
                attempt_no=command.attempt_no if command else None,
            )
            await quarantine(notice)
            log.warning(
                "stage=quarantine digest=%s payment_id=%s attempt_no=%s error=%s",
                notice.digest,
                notice.payment_id,
                notice.attempt_no,
                notice.reason_code,
            )
            return
        log.info(
            "stage=process payment_id=%s message_id=%s attempt_no=%d elapsed_ms=%.0f",
            command.payment_id,
            raw.message_id,
            command.attempt_no,
            (monotonic() - started) * 1000,
        )

    @broker.subscriber(
        queue,
        exchange,
        ack_policy=AckPolicy.MANUAL,
        no_reply=True,
        decoder=_body,
    )
    async def handle(body: bytes, msg: RabbitMessage) -> None:
        nonlocal retry_delay
        try:
            await dispatch(body, msg)
        except Exception as exc:
            # No durable result or confirmed quarantine exists yet.
            log.warning("Delivery deferred error=%s delay_s=%d", type(exc).__name__, retry_delay)
            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 30)
            await msg.nack(requeue=True)
        else:
            retry_delay = 1
            await msg.ack()
