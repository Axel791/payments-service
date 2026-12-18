from collections.abc import Awaitable, Callable
from secrets import compare_digest
from typing import Annotated

from fastapi import Depends, HTTPException, Request
from fastapi.security import APIKeyHeader

API_KEY_HEADER = "X-API-Key"
_API_KEY = APIKeyHeader(name=API_KEY_HEADER, scheme_name="ApiKey", auto_error=False)


def require_api_key(api_key: str) -> Callable[..., Awaitable[None]]:
    async def authenticate(request: Request, key: Annotated[str | None, Depends(_API_KEY)]) -> None:
        if (
            key is None
            or len(request.headers.getlist(API_KEY_HEADER)) != 1
            or not compare_digest(key.encode("latin-1"), api_key.encode())
        ):
            raise HTTPException(401, "A valid API key is required.", {"WWW-Authenticate": "APIKey"})

    return authenticate
