from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from decimal import Decimal
from typing import Protocol
from uuid import UUID

from payments_service.modules.payments.domain.models import Message, Payment, PaymentData, Status

type Transaction = Callable[[], AbstractAsyncContextManager[object]]


class PaymentRepository(Protocol):
    async def create(self, key: str, data: PaymentData) -> tuple[Payment, bool]: ...
    async def get(self, payment_id: UUID) -> Payment | None: ...
    async def get_for_processing(self, message: Message) -> Payment | None: ...

    async def set_result(
        self, payment_id: UUID, attempt: int, status: Status
    ) -> Payment | None: ...

    async def finish(
        self,
        message: Message,
        *,
        expected_status: Status,
        followup: tuple[Message, int] | None,
    ) -> bool: ...


class OutboxRepository(Protocol):
    async def due(self) -> Message | None: ...
    async def published(self, message: Message) -> None: ...
    async def postpone(self, message: Message) -> None: ...


class Gateway(Protocol):
    async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status: ...


class WebhookValidator(Protocol):
    def validate(self, url: str) -> None: ...


class WebhookSender(Protocol):
    async def send(self, payment: Payment) -> str | None: ...


class Publisher(Protocol):
    async def publish(self, message: Message) -> None: ...
