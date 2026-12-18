from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from fastapi import Depends, FastAPI

from payments_service.api.auth import require_api_key
from payments_service.api.docs import register_docs
from payments_service.api.errors import register_exception_handlers
from payments_service.api.v1.router import router as payments_v1
from payments_service.config.logging import configure_logging
from payments_service.config.settings import ApiSettings
from payments_service.container import ApiContainer


def create_app(settings: ApiSettings) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with ApiContainer.open(settings) as container:
            app.state.payment_service = container.payment_service
            yield

    app = FastAPI(
        title="Payments",
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
        dependencies=[Depends(require_api_key(settings.api_key.get_secret_value()))],
    )
    register_exception_handlers(app)
    app.include_router(payments_v1)
    if settings.local_docs:
        register_docs(app)
    return app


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
