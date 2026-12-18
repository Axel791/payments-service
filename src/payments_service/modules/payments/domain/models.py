from decimal import Decimal
from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator


class Status(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Action(StrEnum):
    PROCESS = "process"
    NOTIFY = "notify"
    ALREADY_HANDLED = "already_handled"
    INVALID = "invalid"


class PaymentData(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=2, allow_inf_nan=False)
    currency: str = Field(pattern="^(RUB|USD|EUR)$")
    description: str = Field(min_length=1, max_length=512)
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: str = Field(min_length=1, max_length=2048)

    @field_validator("amount")
    @classmethod
    def normalize_amount(cls, value: Decimal) -> Decimal:
        return value.quantize(Decimal("0.01"))

    @field_validator("description")
    @classmethod
    def non_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Description must not be blank")
        return value


class Payment(PaymentData):
    id: UUID
    idempotency_key: str
    status: Status = Status.PENDING
    created_at: AwareDatetime
    processed_at: AwareDatetime | None = None
    attempts_done: int = Field(default=0, ge=0, le=3)
    notified_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def consistent_result(self) -> Self:
        if (self.status is Status.PENDING) != (self.processed_at is None):
            raise ValueError("A terminal payment requires a processing time")
        if self.notified_at is not None and (self.processed_at is None or not self.attempts_done):
            raise ValueError("A notification requires a completed attempt")
        return self

    def action(self, attempt: int) -> Action:
        if self.notified_at is not None or attempt <= self.attempts_done:
            return Action.ALREADY_HANDLED
        if attempt != self.attempts_done + 1:
            return Action.INVALID
        if self.status is Status.PENDING:
            return Action.PROCESS
        return Action.NOTIFY


class Kind(StrEnum):
    PROCESS = "payment.process.v1"
    DEAD = "payment.dead.v1"


class Message(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    payment_id: UUID
    kind: Kind
    attempt_no: int = Field(strict=True, ge=1, le=3)
    reason_code: str | None = Field(default=None, pattern="^[A-Z0-9_]{1,64}$")

    @property
    def message_id(self) -> str:
        return f"{self.payment_id}/{self.kind}/{self.attempt_no}"

    def after_failure(self, reason: str) -> tuple[Self, int]:
        exhausted = self.attempt_no == 3
        return self.__class__(
            payment_id=self.payment_id,
            kind=Kind.DEAD if exhausted else Kind.PROCESS,
            attempt_no=self.attempt_no if exhausted else self.attempt_no + 1,
            reason_code=reason,
        ), 0 if exhausted else 2**self.attempt_no
