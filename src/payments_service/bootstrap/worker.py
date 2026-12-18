import asyncio
import logging

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.modules.payments.application.ports import Publisher, WebhookSender
from payments_service.modules.payments.domain.models import Message
from payments_service.modules.payments.infrastructure.factory import (
    build_processor,
    build_publisher,
)
from payments_service.modules.payments.infrastructure.rabbitmq import (
    EXCHANGE,
    NEW,
    RabbitPublisher,
    broker_for,
    declare_topology,
)
from payments_service.modules.payments.presentation.rabbitmq.consumer import subscribe

log = logging.getLogger(__name__)


async def poll_outbox(
    sessions: async_sessionmaker[AsyncSession], publisher: Publisher, stop: asyncio.Event
) -> None:
    while not stop.is_set():
        try:
            async with sessions() as session:
                if await build_publisher(session, publisher).publish_one():
                    continue
            await asyncio.sleep(0.25)
        except Exception as exc:
            log.error("Outbox unavailable error=%s", type(exc).__name__)
            await asyncio.sleep(1)


async def run_worker(
    sessions: async_sessionmaker[AsyncSession],
    webhooks: WebhookSender,
    broker_url: str,
    stop: asyncio.Event,
) -> None:
    async def process(command: Message) -> None:
        async with sessions() as session:
            await build_processor(session, webhooks)(command)

    broker = broker_for(broker_url)
    publisher = RabbitPublisher(broker)
    subscribe(broker, NEW, EXCHANGE, process, publisher.quarantine)
    async with broker:
        await declare_topology(broker)
        await broker.start()
        log.info("Listening on %s", NEW.name)
        await poll_outbox(sessions, publisher, stop)
