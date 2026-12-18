from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.application.errors import RejectedData, StorageError, StorageUnavailable
from payments_service.infrastructure.postgres.uow import SqlAlchemyUnitOfWork


@pytest.mark.parametrize("operation", ["begin", "commit", "rollback"])
async def test_connection_failures_have_one_application_error(operation: str) -> None:
    session = AsyncMock(spec=AsyncSession)
    session.begin = AsyncMock()
    cause = ConnectionResetError()
    getattr(session, operation).side_effect = cause
    session.in_transaction.return_value = True
    with pytest.raises(StorageUnavailable) as exc:
        async with SqlAlchemyUnitOfWork(session) as uow:
            if operation == "commit":
                await uow.commit()
    assert exc.value.__cause__ is cause


async def test_rollback_failure_does_not_turn_a_permanent_error_into_a_retry() -> None:
    from sqlalchemy.exc import ProgrammingError

    session = AsyncMock(spec=AsyncSession)
    session.begin = AsyncMock()
    session.in_transaction.return_value = True
    session.rollback.side_effect = ConnectionResetError()
    original = ProgrammingError("invalid statement", {}, ValueError())
    with pytest.raises(StorageError) as exc:
        async with SqlAlchemyUnitOfWork(session):
            raise original
    assert not isinstance(exc.value, StorageUnavailable | RejectedData)
    assert exc.value.__cause__ is original
