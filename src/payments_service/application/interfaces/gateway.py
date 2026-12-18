from decimal import Decimal
from typing import Protocol
from uuid import UUID

from payments_service.domain.types import Status


class Gateway(Protocol):
    async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status: ...
