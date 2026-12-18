from collections.abc import AsyncIterator
from secrets import token_urlsafe

import httpx
import pytest
from fastapi import FastAPI
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.config.settings import ApiSettings, DatabaseSettings, WorkerSettings
from payments_service.infrastructure.postgres.database import database
from payments_service.main import create_app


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
async def api(sessions: async_sessionmaker[AsyncSession], api_key: str) -> AsyncIterator[FastAPI]:
    settings = ApiSettings(app_port=8189, api_key=SecretStr(api_key))
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
async def client(api: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api), base_url="http://test"
    ) as http:
        yield http
