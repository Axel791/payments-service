from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue

EXCHANGE = RabbitExchange("payments", durable=True)
NEW = RabbitQueue(
    "payments.new", durable=True, routing_key="new", arguments={"x-single-active-consumer": True}
)
DEAD = RabbitQueue("payments.dlq", durable=True, routing_key="dead")


async def declare_topology(broker: RabbitBroker) -> None:
    exchange = await broker.declare_exchange(EXCHANGE)
    for definition in [NEW, DEAD]:
        queue = await broker.declare_queue(definition)
        await queue.bind(exchange, routing_key=definition.routing())
