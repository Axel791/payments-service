from typing import Protocol

from payments_service.domain.payment import Payment


class WebhookValidator(Protocol):
    def validate(self, url: str) -> None: ...


class WebhookSender(Protocol):
    async def send(self, payment: Payment) -> str | None: ...
