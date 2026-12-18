import asyncio

from alembic import context
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from payments_service.bootstrap.logging import configure_logging
from payments_service.bootstrap.settings import DatabaseSettings
from payments_service.modules.payments.infrastructure.postgres.tables import Base

settings = DatabaseSettings()
configure_logging(settings)
url = settings.database_url()


def run_migrations(connection: Connection | None = None) -> None:
    context.configure(
        connection=connection,
        dialect_name=url.get_backend_name(),
        target_metadata=Base.metadata,
        literal_binds=connection is None,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_online() -> None:
    engine = create_async_engine(url, poolclass=NullPool, hide_parameters=True)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(run_migrations)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    run_migrations()
else:
    asyncio.run(run_online())
