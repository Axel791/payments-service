import asyncpg
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from payments_service.application.errors import RejectedData, StorageError, StorageUnavailable

DATABASE_ERRORS = (SQLAlchemyError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError)
_RETRYABLE = frozenset({"40001", "40P01", "55P03", "57014", "53300", "57P01", "57P02", "57P03"})


def storage_error(exc: Exception) -> StorageError:
    if isinstance(exc, (OSError, PoolTimeout)):
        return StorageUnavailable()
    if isinstance(exc, DBAPIError) and exc.connection_invalidated:
        return StorageUnavailable()
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    state = getattr(original, "sqlstate", None)
    if isinstance(state, str):
        if state.startswith("08") or state in _RETRYABLE:
            return StorageUnavailable()
        # Data exceptions and CHECK violations concern this write. Unknown failures
        # (including a schema mismatch) must not drain the whole queue into quarantine.
        if state.startswith("22") or state == "23514":
            return RejectedData()
    return StorageError()
