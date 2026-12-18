from faststream.rabbit import Channel, RabbitBroker


def broker_for(url: str) -> RabbitBroker:
    return RabbitBroker(
        url,
        default_channel=Channel(prefetch_count=1, publisher_confirms=True, on_return_raises=True),
        timeout=5,
        logger=None,
    )
