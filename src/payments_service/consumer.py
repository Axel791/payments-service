import asyncio
import logging
import signal

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.bootstrap.database import database
from payments_service.bootstrap.settings import WorkerSettings
from payments_service.modules.payments.application.ports import Webhooks
from payments_service.modules.payments.infrastructure.factory import build_publisher
from payments_service.modules.payments.infrastructure.rabbitmq import (
    EXCHANGE,
    NEW,
    RabbitPublisher,
    broker_for,
    declare_topology,
)
from payments_service.modules.payments.presentation.consumers.payments import subscribe

log = logging.getLogger(__name__)


async def run_worker(
    sessions: async_sessionmaker[AsyncSession],
    webhooks: Webhooks,
    broker_url: str,
    stop: asyncio.Event,
) -> None:
    broker = broker_for(broker_url)
    publisher = RabbitPublisher(broker)
    subscribe(broker, NEW, EXCHANGE, sessions, webhooks, publisher.quarantine)
    async with broker:
        await declare_topology(broker)
        await broker.start()
        log.info("Listening on %s", NEW.name)
        while not stop.is_set():
            try:
                async with sessions() as session:
                    if await build_publisher(session, publisher).publish_one():
                        continue
                await asyncio.sleep(0.25)
            except Exception as exc:
                log.error("Outbox unavailable error=%s", type(exc).__name__)
                await asyncio.sleep(1)


async def main() -> None:
    settings = WorkerSettings()
    engine, sessions = database(settings.database_dsn())
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await run_worker(sessions, settings.webhooks(), settings.broker_dsn(), stop)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    asyncio.run(main())
