import logging
import subprocess
import sys
from pathlib import Path

from yarl import URL

from payments_service.config.logging import PrivateFormatter


def test_credentials_are_hidden_in_driver_messages_and_tracebacks() -> None:
    formatter = PrivateFormatter(("broker@account", "long-password", "db_account"))
    try:
        raise RuntimeError('authentication failed for user "db_account"')
    except RuntimeError as exc:
        record = logging.LogRecord(
            "aiormq.connection",
            logging.ERROR,
            "",
            0,
            "Could not connect to %s",
            ("amqp://broker%40account:long-password@rabbit/service",),
            (type(exc), exc, exc.__traceback__),
        )
    output = formatter.format(record)
    assert "broker" not in output and "long-password" not in output and "db_account" not in output
    assert "RuntimeError" in output and "Could not connect" in output


def test_reconnect_hides_driver_encoded_username() -> None:
    username = "orders+eu@example.org"
    url = URL.build(scheme="amqp", host="rabbit", user=username, password="******", path="/queue")
    record = logging.LogRecord(
        "aiormq.connection", logging.WARNING, "", 0, "Reconnecting to %s", (url,), None
    )
    output = PrivateFormatter((username,)).format(record)
    assert "orders" not in output
    assert "Reconnecting to" in output and "rabbit/queue" in output


def test_offline_migrations_keep_logs_out_of_sql() -> None:
    root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head", "--sql"],
        cwd=root,
        env={
            "PYTHONPATH": str(root / "src"),
            "APP_ENV": "prod",
            "LOG_LEVEL": "INFO",
            "POSTGRES_HOST": "db.invalid",
            "POSTGRES_PORT": "6459",
            "POSTGRES_DB": "offline",
            "DB_USER": "offline_user",
            "DB_PASSWORD": "offline_password",
        },
        check=True,
        capture_output=True,
        text=True,
    )
    assert "CREATE TABLE payments" in result.stdout
    assert "INFO alembic" not in result.stdout
    assert "INFO alembic" in result.stderr
    for value in ("offline_user", "offline_password"):
        assert value not in result.stdout + result.stderr
