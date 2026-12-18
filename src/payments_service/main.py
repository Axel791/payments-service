from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payments_service.bootstrap.database import database
from payments_service.bootstrap.settings import ApiSettings
from payments_service.modules.payments.application.ports import Webhooks
from payments_service.modules.payments.presentation.http.errors import register_exception_handlers
from payments_service.modules.payments.presentation.http.router import build_router


def build_api(
    *,
    sessions: async_sessionmaker[AsyncSession],
    api_key: str,
    webhooks: Webhooks,
    owned_engine: AsyncEngine | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if owned_engine is not None:
                await owned_engine.dispose()

    app = FastAPI(title="Payments", openapi_url=None, lifespan=lifespan)
    register_exception_handlers(app)
    app.include_router(build_router(sessions=sessions, api_key=api_key, webhooks=webhooks))
    return app


def create_app() -> FastAPI:
    settings = ApiSettings()
    engine, sessions = database(settings.database_dsn())
    return build_api(
        sessions=sessions,
        api_key=settings.api_key.get_secret_value(),
        webhooks=settings.webhooks(),
        owned_engine=engine,
    )
