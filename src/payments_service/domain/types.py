from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Final

from pydantic import Field

MAX_ATTEMPTS: Final = 3


class Status(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


Amount = Annotated[Decimal, Field(gt=0, max_digits=18, decimal_places=2, allow_inf_nan=False)]
Currency = Annotated[str, Field(pattern="^(RUB|USD|EUR)$")]
Description = Annotated[str, Field(min_length=1, max_length=512)]
WebhookUrl = Annotated[str, Field(min_length=1, max_length=2048)]
