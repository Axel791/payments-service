class IdempotencyConflict(Exception):
    pass


class InvalidWebhook(Exception):
    pass


class PaymentNotFound(Exception):
    pass


class InvalidMessage(Exception):
    pass


class StorageError(Exception):
    """A persistence operation failed."""


class StorageUnavailable(StorageError):
    """The operation may be retried after a temporary failure."""
