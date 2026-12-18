import logging
from types import TracebackType
from typing import Self

from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.application.errors import StorageError, StorageUnavailable
from payments_service.infrastructure.postgres.errors import (
    DATABASE_ERRORS,
    is_transient,
)

log = logging.getLogger(__name__)


def _storage_error(exc: Exception) -> StorageError:
    return StorageUnavailable() if is_transient(exc) else StorageError()


class SqlAlchemyUnitOfWork:
    """A handler can open several short transactions on one session."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def __aenter__(self) -> Self:
        try:
            await self._session.begin()
        except DATABASE_ERRORS as exc:
            raise _storage_error(exc) from exc
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._session.in_transaction():
            try:
                await self._session.rollback()
            except DATABASE_ERRORS as cleanup:
                if exc is None:
                    raise _storage_error(cleanup) from cleanup
                # Preserve the original error, including cancellations and domain conflicts.
                log.warning("Rollback failed error=%s", type(cleanup).__name__)
        if isinstance(exc, DATABASE_ERRORS):
            raise _storage_error(exc) from exc

    async def commit(self) -> None:
        await self._session.commit()
