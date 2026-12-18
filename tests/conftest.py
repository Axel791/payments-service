import os
from collections.abc import AsyncIterator

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.bootstrap.database import database


@pytest.fixture
def api_key() -> str:
    return "test-api-key"


@pytest.fixture
async def sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql+asyncpg://tests:tests@127.0.0.1:55471/payments_test",
    )
    if not (make_url(url).database or "").endswith("_test"):
        raise RuntimeError("TEST_DATABASE_URL must point to a dedicated *_test database")
    engine, factory = database(url)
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
    from payments_service.modules.payments.infrastructure.webhook import WebhookClient

    app = build_api(
        sessions=sessions,
        api_key=api_key,
        webhooks=WebhookClient(allowed_urls=(), test_url=None, secret=None),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as http:
        yield http
