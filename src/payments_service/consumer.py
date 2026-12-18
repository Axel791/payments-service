import asyncio
import signal

from payments_service.bootstrap.database import database
from payments_service.bootstrap.logging import configure_logging
from payments_service.bootstrap.settings import WorkerSettings
from payments_service.bootstrap.worker import run_worker
from payments_service.modules.payments.infrastructure.webhook import WebhookClient


async def main() -> None:
    settings = WorkerSettings()
    configure_logging(settings)
    webhooks = WebhookClient(
        settings.webhook_policy, secret=settings.webhook_secret.get_secret_value()
    )
    engine, sessions = database(settings.database_url())
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await run_worker(sessions, webhooks, settings.broker_url(), stop)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
