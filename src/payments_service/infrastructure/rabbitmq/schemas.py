import json
from typing import Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from payments_service.application.errors import InvalidMessage
from payments_service.application.messages import JobKind, PaymentJob
from payments_service.utils.json import reject_duplicate_keys

EVENT_TYPE = {JobKind.PROCESS: "payment.process.v1", JobKind.DEAD: "payment.dead.v1"}


class QuarantineNotice(BaseModel):
    type: Literal["payment.invalid.v1"] = "payment.invalid.v1"
    reason_code: Literal["INVALID_MESSAGE", "PAYMENT_DATA_ERROR"]
    digest: str
    payment_id: UUID | None = None
    attempt_no: int | None = None


class PaymentEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")
    message_id: str
    type: str
    payment_id: UUID
    attempt_no: int = Field(strict=True)
    reason_code: str | None

    @classmethod
    def from_job(cls, job: PaymentJob) -> Self:
        event_type = EVENT_TYPE[job.kind]
        return cls(
            type=event_type,
            payment_id=job.payment_id,
            attempt_no=job.attempt_no,
            reason_code=job.reason_code,
            message_id=f"{job.payment_id}/{event_type}/{job.attempt_no}",
        )

    @classmethod
    def decode_job(
        cls, body: bytes, *, message_id: str | None, correlation_id: str | None
    ) -> PaymentJob:
        try:
            envelope = cls.model_validate(
                json.loads(body.decode("utf-8"), object_pairs_hook=reject_duplicate_keys)
            )
            job = PaymentJob(
                kind=JobKind.PROCESS,
                payment_id=envelope.payment_id,
                attempt_no=envelope.attempt_no,
                reason_code=envelope.reason_code,
            )
        except (ValueError, RecursionError) as exc:
            raise InvalidMessage from exc
        if (
            envelope != cls.from_job(job)
            or message_id != envelope.message_id
            or correlation_id != str(job.payment_id)
        ):
            raise InvalidMessage
        return job
