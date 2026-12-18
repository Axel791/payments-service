from payments_service.application.messages import MAX_ATTEMPTS, JobKind, PaymentJob


def after_failure(job: PaymentJob, reason: str) -> tuple[PaymentJob, int]:
    """The gateway and notification share a single attempt budget."""
    exhausted = job.attempt_no == MAX_ATTEMPTS
    followup = PaymentJob(
        payment_id=job.payment_id,
        kind=JobKind.DEAD if exhausted else JobKind.PROCESS,
        attempt_no=job.attempt_no if exhausted else job.attempt_no + 1,
        reason_code=reason,
    )
    return followup, 0 if exhausted else 2**job.attempt_no
