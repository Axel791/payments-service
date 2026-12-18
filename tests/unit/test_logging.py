import logging

from payments_service.bootstrap.logging import PrivateFormatter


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
