"""Create payments and outbox."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "payments",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("amount", sa.Numeric(precision=18, scale=2), nullable=False),
        sa.Column("currency", sa.Text(), nullable=False),
        sa.Column("description", sa.String(length=512), nullable=False),
        sa.Column("metadata", postgresql.JSONB(), server_default="{}", nullable=False),
        sa.Column("webhook_url", sa.String(length=2048), nullable=False),
        sa.Column("status", sa.Text(), server_default="pending", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("attempts_done", sa.SmallInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("notified_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("(status = 'pending') = (processed_at IS NULL)"),
        sa.CheckConstraint("amount > 0 AND amount <> 'NaN'::numeric"),
        sa.CheckConstraint("btrim(description) <> ''"),
        sa.CheckConstraint("currency IN ('RUB', 'USD', 'EUR')"),
        sa.CheckConstraint("idempotency_key ~ '^[a-zA-Z0-9._:-]+$'"),
        sa.CheckConstraint("jsonb_typeof(metadata) = 'object'"),
        sa.CheckConstraint("status IN ('pending', 'succeeded', 'failed')"),
        sa.CheckConstraint("webhook_url <> ''"),
        sa.CheckConstraint("attempts_done BETWEEN 0 AND 3"),
        sa.CheckConstraint(
            "notified_at IS NULL OR (processed_at IS NOT NULL "
            "AND notified_at >= processed_at AND attempts_done > 0)"
        ),
        sa.CheckConstraint("processed_at IS NULL OR processed_at >= created_at"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("idempotency_key"),
    )
    op.create_table(
        "outbox",
        sa.Column("payment_id", sa.Uuid(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("attempt_no", sa.SmallInteger(), nullable=False),
        sa.Column("reason_code", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("publish_failures", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "(kind = 'payment.process.v1' AND attempt_no = 1) = (reason_code IS NULL)"
        ),
        sa.CheckConstraint("kind <> 'payment.dead.v1' OR attempt_no = 3"),
        sa.CheckConstraint("kind IN ('payment.process.v1', 'payment.dead.v1')"),
        sa.CheckConstraint("attempt_no BETWEEN 1 AND 3"),
        sa.CheckConstraint("available_at >= created_at"),
        sa.CheckConstraint("publish_failures >= 0"),
        sa.CheckConstraint("published_at IS NULL OR published_at >= available_at"),
        sa.ForeignKeyConstraint(["payment_id"], ["payments.id"]),
        sa.PrimaryKeyConstraint("payment_id", "kind", "attempt_no"),
    )
    op.create_index(
        "ix_outbox_due",
        "outbox",
        ["available_at", "payment_id"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_due", table_name="outbox")
    op.drop_table("outbox")
    op.drop_table("payments")
