class TransientError(Exception):
    """Failure that may succeed if retried (database down, network blip)."""


class PermanentError(Exception):
    """Failure that will never succeed for this message (bad data). Goes to the DLQ."""


class RetryLater(Exception):
    """The message could not be finalized now.

    The consumer must NOT commit its offset: it seeks back and redelivers it later.
    This is how an infrastructure outage is kept out of the DLQ — the DLQ is for
    poison messages, not for "the database was down for five minutes".
    """
