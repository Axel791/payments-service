from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from faststream.rabbit import RabbitBroker

from payments_service.application.messages import JobKind, PaymentJob
from payments_service.application.retry import after_failure
from payments_service.infrastructure.rabbitmq.publisher import RabbitPublisher
from payments_service.infrastructure.rabbitmq.schemas import PaymentEnvelope


def test_attempt_ids_and_dead_letter() -> None:
    first = PaymentJob(payment_id=uuid4(), kind=JobKind.PROCESS, attempt_no=1)
    second, wait = after_failure(first, "HOOK_503")
    assert wait == 2
    third, wait = after_failure(second, "HOOK_503")
    assert wait == 4
    dead, wait = after_failure(third, "HOOK_TIMEOUT")
    assert wait == 0
    assert dead.attempt_no == third.attempt_no == 3
    assert dead.kind is JobKind.DEAD
    assert len({PaymentEnvelope.from_job(m).message_id for m in [first, second, third, dead]}) == 4


@pytest.mark.parametrize("kind", [JobKind.PROCESS, JobKind.DEAD])
async def test_publish_logs_identify_each_attempt_without_leaking_broker_details(
    kind: JobKind, caplog: pytest.LogCaptureFixture
) -> None:
    broker = AsyncMock(spec=RabbitBroker)
    broker.publish.side_effect = TimeoutError("private broker error")
    job = PaymentJob(payment_id=uuid4(), kind=kind, attempt_no=3, reason_code="HOOK_503")
    with pytest.raises(TimeoutError):
        await RabbitPublisher(broker).publish(job)
    assert f"message_id={PaymentEnvelope.from_job(job).message_id}" in caplog.text
    assert f"payment_id={job.payment_id}" in caplog.text
    assert "attempt_no=3" in caplog.text
    assert "stage=publish" in caplog.text
    assert "elapsed_ms=" in caplog.text and "error=TimeoutError" in caplog.text
    assert "private broker error" not in caplog.text
