import asyncio
import hashlib
import logging
from collections.abc import Awaitable, Callable
from time import monotonic
from uuid import UUID

from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.annotations import RabbitMessage
from pydantic import BaseModel, ConfigDict, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.modules.payments.application.ports import Webhooks
from payments_service.modules.payments.domain.errors import InvalidMessage
from payments_service.modules.payments.domain.models import Kind, Message
from payments_service.modules.payments.infrastructure.factory import build_processor

log = logging.getLogger(__name__)


class Envelope(BaseModel):
    model_config = ConfigDict(extra="forbid")
    message_id: str
    type: Kind
    payment_id: UUID
    attempt_no: int
    reason_code: str | None

    def command(self) -> Message:
        result = Message(
            kind=self.type,
            payment_id=self.payment_id,
            attempt_no=self.attempt_no,
            reason_code=self.reason_code,
        )
        if self.message_id != result.message_id or self.type is not Kind.PROCESS:
            raise InvalidMessage
        return result


def _parse(body: bytes, msg: RabbitMessage) -> Message:
    try:
        command = Envelope.model_validate_json(body, strict=True).command()
    except ValidationError as exc:
        raise InvalidMessage from exc
    if msg.raw_message.message_id != command.message_id or msg.raw_message.correlation_id != str(
        command.payment_id
    ):
        raise InvalidMessage
    return command


def _body(message: RabbitMessage) -> bytes:
    # Decode inside the handler so malformed JSON also gets an explicit ACK or NACK.
    return bytes(message.body)


def subscribe(
    broker: RabbitBroker,
    queue: RabbitQueue,
    exchange: RabbitExchange,
    sessions: async_sessionmaker[AsyncSession],
    webhooks: Webhooks,
    quarantine: Callable[[str], Awaitable[None]],
) -> None:
    @broker.subscriber(
        queue,
        exchange,
        ack_policy=AckPolicy.MANUAL,
        no_reply=True,
        decoder=_body,
    )
    async def handle(body: bytes, msg: RabbitMessage) -> None:
        started = monotonic()
        try:
            try:
                command = _parse(body, msg)
                async with sessions() as session:
                    await build_processor(session, webhooks)(command)
                log.info(
                    "Handled id=%s elapsed_ms=%.0f",
                    command.message_id,
                    (monotonic() - started) * 1000,
                )
            except InvalidMessage:
                await quarantine(hashlib.sha256(body).hexdigest())
        except Exception as exc:
            # Failed storage or failed quarantine: no durable successor exists yet.
            log.warning("Delivery deferred error=%s", type(exc).__name__)
            await asyncio.sleep(1)
            await msg.nack(requeue=True)
        else:
            await msg.ack()
