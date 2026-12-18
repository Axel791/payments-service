from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Numeric,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from payments_service.application.messages import JobKind

# These values belong to the persisted schema and survive changes to the broker.
STORED_KIND = {JobKind.PROCESS: "payment.process.v1", JobKind.DEAD: "payment.dead.v1"}
JOB_KIND = {value: key for key, value in STORED_KIND.items()}


class Base(DeclarativeBase):
    # Explicit names keep Alembic from retroactively naming constraints in revision 0001.
    pass


class PaymentRow(Base):
    __tablename__ = "payments"
    __table_args__ = (
        PrimaryKeyConstraint(name="pk_payments"),
        UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        CheckConstraint(
            "idempotency_key ~ '^[a-zA-Z0-9._:-]+$'", name="ck_payments_idempotency_key_format"
        ),
        CheckConstraint(
            "amount > 0 AND amount <> 'NaN'::numeric", name="ck_payments_amount_positive_finite"
        ),
        CheckConstraint("currency IN ('RUB', 'USD', 'EUR')", name="ck_payments_currency_valid"),
        CheckConstraint("btrim(description) <> ''", name="ck_payments_description_not_blank"),
        CheckConstraint("jsonb_typeof(metadata) = 'object'", name="ck_payments_metadata_object"),
        CheckConstraint("webhook_url <> ''", name="ck_payments_webhook_url_not_empty"),
        CheckConstraint(
            "status IN ('pending', 'succeeded', 'failed')", name="ck_payments_status_valid"
        ),
        CheckConstraint("attempts_done BETWEEN 0 AND 3", name="ck_payments_attempts_done_range"),
        CheckConstraint(
            "(status = 'pending') = (processed_at IS NULL)",
            name="ck_payments_processed_at_matches_status",
        ),
        CheckConstraint(
            "processed_at IS NULL OR processed_at >= created_at",
            name="ck_payments_processing_after_creation",
        ),
        CheckConstraint(
            "notified_at IS NULL OR (processed_at IS NOT NULL "
            "AND notified_at >= processed_at AND attempts_done > 0)",
            name="ck_payments_notification_after_processing",
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(128))
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2))
    currency: Mapped[str] = mapped_column(Text)
    description: Mapped[str] = mapped_column(String(512))
    metadata_: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB, server_default="{}")
    webhook_url: Mapped[str] = mapped_column(String(2048))
    status: Mapped[str] = mapped_column(Text, server_default="pending")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts_done: Mapped[int] = mapped_column(SmallInteger, server_default=text("0"))
    notified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OutboxRow(Base):
    __tablename__ = "outbox"
    __table_args__ = (
        PrimaryKeyConstraint(name="pk_outbox"),
        CheckConstraint(
            "kind IN ('payment.process.v1', 'payment.dead.v1')", name="ck_outbox_kind_valid"
        ),
        CheckConstraint("attempt_no BETWEEN 1 AND 3", name="ck_outbox_attempt_no_range"),
        CheckConstraint("publish_failures >= 0", name="ck_outbox_publish_failures_nonnegative"),
        CheckConstraint(
            "kind <> 'payment.dead.v1' OR attempt_no = 3",
            name="ck_outbox_dead_letter_on_final_attempt",
        ),
        CheckConstraint(
            "(kind = 'payment.process.v1' AND attempt_no = 1) = (reason_code IS NULL)",
            name="ck_outbox_reason_required_after_first_attempt",
        ),
        CheckConstraint("available_at >= created_at", name="ck_outbox_available_after_creation"),
        CheckConstraint(
            "published_at IS NULL OR published_at >= available_at",
            name="ck_outbox_published_after_availability",
        ),
        CheckConstraint(
            """reason_code COLLATE "C" ~ '^[A-Z0-9_]{1,64}$'""",
            name="ck_outbox_reason_code_format",
        ),
        Index(
            "ix_outbox_due",
            "available_at",
            "payment_id",
            postgresql_where=text("published_at IS NULL"),
        ),
    )

    payment_id: Mapped[UUID] = mapped_column(
        ForeignKey("payments.id", name="fk_outbox_payment_id_payments"), primary_key=True
    )
    kind: Mapped[str] = mapped_column(Text, primary_key=True)
    attempt_no: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    reason_code: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    publish_failures: Mapped[int] = mapped_column(server_default=text("0"))
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
