from collections.abc import AsyncIterator
from secrets import token_urlsafe

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.bootstrap.database import database
from payments_service.bootstrap.settings import DatabaseSettings, WorkerSettings


@pytest.fixture
def api_key() -> str:
    return token_urlsafe(32)


@pytest.fixture
def broker_url() -> str:
    settings = WorkerSettings()
    if settings.app_env != "local" or not settings.rabbitmq_vhost.endswith("_test"):
        raise RuntimeError("Use a dedicated *_test virtual host")
    return settings.broker_url()


@pytest.fixture
async def sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    settings = DatabaseSettings()
    if settings.app_env != "local" or not settings.postgres_db.endswith("_test"):
        raise RuntimeError("Use a dedicated *_test database")
    engine, factory = database(settings.database_url())
    try:
        async with engine.begin() as connection:
            await connection.execute(text("TRUNCATE outbox, payments"))
        yield factory
    finally:
        await engine.dispose()


@pytest.fixture
async def client(
    sessions: async_sessionmaker[AsyncSession], api_key: str
) -> AsyncIterator[httpx.AsyncClient]:
    from payments_service.main import build_api
    from payments_service.modules.payments.infrastructure.webhook import WebhookPolicy

    app = build_api(
        sessions=sessions,
        api_key=api_key,
        webhook_policy=WebhookPolicy(allowed_urls=(), test_url=None),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as http:
        yield http
