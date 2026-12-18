from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from typing import Annotated

from fastapi import Depends, Request

from payments_service.application.services.payment import PaymentService


async def get_payment_service(request: Request) -> AsyncIterator[PaymentService]:
    factory: Callable[[], AbstractAsyncContextManager[PaymentService]] = (
        request.app.state.payment_service
    )
    async with factory() as service:
        yield service


PaymentServiceDep = Annotated[PaymentService, Depends(get_payment_service)]
