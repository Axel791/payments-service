from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from payments_service.domain.types import MAX_ATTEMPTS as MAX_ATTEMPTS


class JobKind(StrEnum):
    PROCESS = "process"
    DEAD = "dead"


class PaymentJob(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    payment_id: UUID
    kind: JobKind
    attempt_no: int = Field(strict=True, ge=1, le=MAX_ATTEMPTS)
    reason_code: str | None = Field(default=None, pattern="^[A-Z0-9_]{1,64}$")
