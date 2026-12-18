from sqlalchemy import URL
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


def database(url: URL) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(
        url,
        pool_pre_ping=True,
        pool_timeout=5,
        hide_parameters=True,
        connect_args={
            "timeout": 5,
            "server_settings": {
                "application_name": "payments-service",
                "lock_timeout": "3000",
                "statement_timeout": "8000",
            },
        },
    )
    return engine, async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
