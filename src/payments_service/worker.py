import asyncio
import logging
import signal
from pathlib import Path
from tempfile import gettempdir
from time import monotonic

from faststream.rabbit import RabbitBroker

from payments_service.application.messages import PaymentJob
from payments_service.config.logging import configure_logging
from payments_service.config.settings import WorkerSettings
from payments_service.consumers.payments import subscribe
from payments_service.container import WorkerContainer
from payments_service.infrastructure.rabbitmq.broker import broker_for
from payments_service.infrastructure.rabbitmq.publisher import RabbitPublisher
from payments_service.infrastructure.rabbitmq.topology import EXCHANGE, NEW, declare_topology

log = logging.getLogger(__name__)
HEARTBEAT = Path(gettempdir()) / "payments-consumer.ready"


async def poll_outbox(
    container: WorkerContainer, broker: RabbitBroker, stop: asyncio.Event
) -> None:
    next_check = monotonic()
    while not stop.is_set():
        try:
            async with container.outbox_service() as service:
                had_work = await service.publish_one()
            # Only signal readiness after subscription and a successful database poll.
            if monotonic() >= next_check:
                if await broker.ping(timeout=1):
                    await asyncio.to_thread(HEARTBEAT.touch)
                next_check = monotonic() + 3
            if not had_work:
                await asyncio.sleep(0.25)
        except Exception as exc:
            log.error("Outbox unavailable error=%s", type(exc).__name__)
            await asyncio.sleep(1)


async def run_worker(settings: WorkerSettings, stop: asyncio.Event) -> None:
    await asyncio.to_thread(HEARTBEAT.unlink, missing_ok=True)
    broker = broker_for(settings.broker_url())
    publisher = RabbitPublisher(broker)
    async with WorkerContainer.open(settings, publisher) as container:

        async def process(job: PaymentJob) -> None:
            async with container.processing_service() as service:
                await service.process(job)

        subscribe(broker, NEW, EXCHANGE, process, publisher.quarantine)
        async with broker:
            await declare_topology(broker)
            await broker.start()
            log.info("Listening on %s", NEW.name)
            try:
                await poll_outbox(container, broker, stop)
            finally:
                await asyncio.to_thread(HEARTBEAT.unlink, missing_ok=True)


async def main() -> None:
    settings = WorkerSettings()
    configure_logging(settings)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await run_worker(settings, stop)


if __name__ == "__main__":
    asyncio.run(main())
