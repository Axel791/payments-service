import asyncio

from faststream.rabbit import Channel, RabbitBroker, RabbitExchange, RabbitQueue
from pamqp.commands import Basic

from payments_service.modules.payments.domain.models import Kind, Message

EXCHANGE = RabbitExchange("payments", durable=True)
NEW = RabbitQueue(
    "payments.new", durable=True, routing_key="new", arguments={"x-single-active-consumer": True}
)
DEAD = RabbitQueue("payments.dlq", durable=True, routing_key="dead")


def broker_for(url: str) -> RabbitBroker:
    return RabbitBroker(
        url,
        default_channel=Channel(prefetch_count=1, publisher_confirms=True, on_return_raises=True),
        timeout=5,
        logger=None,
    )


async def declare_topology(broker: RabbitBroker) -> None:
    exchange = await broker.declare_exchange(EXCHANGE)
    for definition in [NEW, DEAD]:
        queue = await broker.declare_queue(definition)
        await queue.bind(exchange, routing_key=definition.routing())


class RabbitPublisher:
    def __init__(self, broker: RabbitBroker) -> None:
        self._broker = broker

    async def publish(self, message: Message) -> None:
        body = message.model_dump(mode="json")
        body["type"] = body.pop("kind")
        body["message_id"] = message.message_id
        await self._send(
            body,
            NEW if message.kind is Kind.PROCESS else DEAD,
            message.message_id,
            str(message.payment_id),
        )

    async def quarantine(self, fingerprint: str) -> None:
        # Do not reflect arbitrary incoming bytes or headers into the dead letter queue.
        await self._send(
            {"type": "payment.invalid.v1", "reason_code": "INVALID_MESSAGE", "digest": fingerprint},
            DEAD,
            fingerprint,
            fingerprint,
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
