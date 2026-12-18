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
    SmallInteger,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class PaymentRow(Base):
    __tablename__ = "payments"
    __table_args__ = (
        CheckConstraint("idempotency_key ~ '^[a-zA-Z0-9._:-]+$'"),
        CheckConstraint("amount > 0 AND amount <> 'NaN'::numeric"),
        CheckConstraint("currency IN ('RUB', 'USD', 'EUR')"),
        CheckConstraint("btrim(description) <> ''"),
        CheckConstraint("jsonb_typeof(metadata) = 'object'"),
        CheckConstraint("webhook_url <> ''"),
        CheckConstraint("status IN ('pending', 'succeeded', 'failed')"),
        CheckConstraint("attempts_done BETWEEN 0 AND 3"),
        CheckConstraint("(status = 'pending') = (processed_at IS NULL)"),
        CheckConstraint("processed_at IS NULL OR processed_at >= created_at"),
        CheckConstraint(
            "notified_at IS NULL OR (processed_at IS NOT NULL "
            "AND notified_at >= processed_at AND attempts_done > 0)"
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), unique=True)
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
        CheckConstraint("kind IN ('payment.process.v1', 'payment.dead.v1')"),
        CheckConstraint("attempt_no BETWEEN 1 AND 3"),
        CheckConstraint("publish_failures >= 0"),
        CheckConstraint("kind <> 'payment.dead.v1' OR attempt_no = 3"),
        CheckConstraint("(kind = 'payment.process.v1' AND attempt_no = 1) = (reason_code IS NULL)"),
        CheckConstraint("available_at >= created_at"),
        CheckConstraint("published_at IS NULL OR published_at >= available_at"),
        Index(
            "ix_outbox_due",
            "available_at",
            "payment_id",
            postgresql_where=text("published_at IS NULL"),
        ),
    )

    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"), primary_key=True)
    kind: Mapped[str] = mapped_column(Text, primary_key=True)
    attempt_no: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    reason_code: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    publish_failures: Mapped[int] = mapped_column(server_default=text("0"))
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
