from typing import Protocol

from payments_service.application.messages import PaymentJob


class Publisher(Protocol):
    async def publish(self, message: PaymentJob) -> None: ...
