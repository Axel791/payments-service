from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from decimal import Decimal
from typing import Protocol
from uuid import UUID

from payments_service.modules.payments.domain.models import Message, Payment, PaymentData, Status

type Transaction = Callable[[], AbstractAsyncContextManager[object]]


class Store(Protocol):
    async def create(self, key: str, data: PaymentData) -> tuple[Payment, bool]: ...
    async def get(self, payment_id: UUID) -> Payment | None: ...
    async def has_message(self, message: Message) -> bool: ...

    async def set_result(self, payment_id: UUID, attempt: int, status: Status) -> bool: ...

    async def finish(
        self,
        message: Message,
        *,
        delivered: bool,
        pending: bool,
        followup: Message | None,
        delay: int,
    ) -> bool: ...

    async def due(self) -> Message | None: ...
    async def published(self, message: Message) -> None: ...
    async def postpone(self, message: Message) -> None: ...


class Gateway(Protocol):
    async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status: ...


class Webhooks(Protocol):
    def validate(self, url: str) -> None: ...
    async def send(self, payment: Payment) -> str | None: ...


class Publisher(Protocol):
    async def publish(self, message: Message) -> None: ...
