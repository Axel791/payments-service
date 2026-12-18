from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payments_service.bootstrap.database import database
from payments_service.bootstrap.logging import configure_logging
from payments_service.bootstrap.settings import ApiSettings
from payments_service.modules.payments.application.ports import WebhookValidator
from payments_service.modules.payments.presentation.http.docs import register_docs
from payments_service.modules.payments.presentation.http.errors import register_exception_handlers
from payments_service.modules.payments.presentation.http.router import build_router


def build_api(
    *,
    sessions: async_sessionmaker[AsyncSession],
    api_key: str,
    webhook_policy: WebhookValidator,
    owned_engine: AsyncEngine | None = None,
    local_docs: bool = False,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if owned_engine is not None:
                await owned_engine.dispose()

    app = FastAPI(
        title="Payments", openapi_url=None, docs_url=None, redoc_url=None, lifespan=lifespan
    )
    register_exception_handlers(app)
    app.include_router(
        build_router(sessions=sessions, api_key=api_key, webhook_policy=webhook_policy)
    )
    if local_docs:
        register_docs(app, api_key=api_key)
    return app


def create_app(settings: ApiSettings) -> FastAPI:
    engine, sessions = database(settings.database_url())
    return build_api(
        sessions=sessions,
        api_key=settings.api_key.get_secret_value(),
        webhook_policy=settings.webhook_policy,
        owned_engine=engine,
        local_docs=settings.local_docs,
    )


if __name__ == "__main__":
    settings = ApiSettings()
    configure_logging(settings)
    uvicorn.run(
        create_app(settings),
        host="0.0.0.0",
        port=settings.app_port,
        log_level=settings.log_level.lower(),
        log_config=None,
        access_log=False,
    )
