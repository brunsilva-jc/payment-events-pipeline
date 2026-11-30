import psycopg
from psycopg_pool import ConnectionPool, PoolTimeout

from payments_pipeline.errors import PermanentError, TransientError
from payments_pipeline.models import PaymentEvent

# ON CONFLICT DO NOTHING is the idempotency guarantee: a redelivered event_id is a no-op,
# and rowcount tells us whether it was new.
INSERT_PAYMENT = """
INSERT INTO payments (event_id, merchant_id, amount, currency, method, status, occurred_at)
VALUES (%(event_id)s, %(merchant_id)s, %(amount)s, %(currency)s, %(method)s, %(status)s,
        %(occurred_at)s)
ON CONFLICT (event_id) DO NOTHING
"""


DELETE_OLD_PAYMENTS = "DELETE FROM payments WHERE stored_at < now() - make_interval(days => %s)"


class PostgresPaymentRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    def save(self, event: PaymentEvent) -> bool:
        try:
            with self._pool.connection() as conn, conn.cursor() as cur:
                cur.execute(INSERT_PAYMENT, event.model_dump())
                return cur.rowcount == 1
        except (psycopg.OperationalError, PoolTimeout) as exc:
            raise TransientError(str(exc)) from exc
        except (psycopg.DataError, psycopg.IntegrityError) as exc:
            raise PermanentError(str(exc)) from exc

    def prune(self, older_than_days: int) -> int:
        """Delete payments stored more than `older_than_days` ago. Returns rows deleted."""
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(DELETE_OLD_PAYMENTS, (older_than_days,))
            return cur.rowcount
