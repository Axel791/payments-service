"""Name payment constraints and enforce the outbox reason code format."""

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


# PostgreSQL assigned these names when revision 0001 created the tables.
_RENAMES = {
    "payments": {
        "payments_pkey": "pk_payments",
        "payments_idempotency_key_key": "uq_payments_idempotency_key",
        "payments_idempotency_key_check": "ck_payments_idempotency_key_format",
        "payments_amount_check": "ck_payments_amount_positive_finite",
        "payments_currency_check": "ck_payments_currency_valid",
        "payments_description_check": "ck_payments_description_not_blank",
        "payments_metadata_check": "ck_payments_metadata_object",
        "payments_webhook_url_check": "ck_payments_webhook_url_not_empty",
        "payments_status_check": "ck_payments_status_valid",
        "payments_attempts_done_check": "ck_payments_attempts_done_range",
        "payments_check": "ck_payments_processed_at_matches_status",
        "payments_check1": "ck_payments_notification_after_processing",
        "payments_check2": "ck_payments_processing_after_creation",
    },
    "outbox": {
        "outbox_pkey": "pk_outbox",
        "outbox_payment_id_fkey": "fk_outbox_payment_id_payments",
        "outbox_kind_check": "ck_outbox_kind_valid",
        "outbox_attempt_no_check": "ck_outbox_attempt_no_range",
        "outbox_publish_failures_check": "ck_outbox_publish_failures_nonnegative",
        "outbox_check": "ck_outbox_reason_required_after_first_attempt",
        "outbox_check1": "ck_outbox_dead_letter_on_final_attempt",
        "outbox_check2": "ck_outbox_available_after_creation",
        "outbox_check3": "ck_outbox_published_after_availability",
    },
}


def upgrade() -> None:
    for table, names in _RENAMES.items():
        for old, new in names.items():
            op.execute(f"ALTER TABLE {table} RENAME CONSTRAINT {old} TO {new}")

    op.create_check_constraint(
        "ck_outbox_reason_code_format",
        "outbox",
        """reason_code COLLATE "C" ~ '^[A-Z0-9_]{1,64}$'""",
    )


def downgrade() -> None:
    op.drop_constraint("ck_outbox_reason_code_format", "outbox", type_="check")
    for table, names in _RENAMES.items():
        for old, new in names.items():
            op.execute(f"ALTER TABLE {table} RENAME CONSTRAINT {new} TO {old}")
