from decimal import Decimal
from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from payments_service.domain.errors import InvalidDecision
from payments_service.domain.types import (
    MAX_ATTEMPTS,
    Amount,
    Currency,
    Description,
    Status,
    WebhookUrl,
)


class Action(StrEnum):
    PROCESS = "process"
    NOTIFY = "notify"
    ALREADY_HANDLED = "already_handled"
    INVALID = "invalid"


class PaymentData(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    amount: Amount
    currency: Currency
    description: Description
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: WebhookUrl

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
    attempts_done: int = Field(default=0, ge=0, le=MAX_ATTEMPTS)
    notified_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def consistent_result(self) -> Self:
        if (self.status is Status.PENDING) != (self.processed_at is None):
            raise ValueError("A terminal payment requires a processing time")
        if self.processed_at is not None and self.processed_at < self.created_at:
            raise ValueError("Processing cannot precede payment creation")
        if self.notified_at is not None:
            if self.processed_at is None or not self.attempts_done:
                raise ValueError("A notification requires a completed attempt")
            if self.notified_at < self.processed_at:
                raise ValueError("Notification cannot precede processing")
        return self

    def action(self, attempt: int) -> Action:
        if self.notified_at is not None or attempt <= self.attempts_done:
            return Action.ALREADY_HANDLED
        if attempt > MAX_ATTEMPTS or attempt != self.attempts_done + 1:
            return Action.INVALID
        if self.status is Status.PENDING:
            return Action.PROCESS
        return Action.NOTIFY

    def validate_decision(self, decision: Status) -> None:
        if self.status is not Status.PENDING or decision not in (Status.SUCCEEDED, Status.FAILED):
            raise InvalidDecision
