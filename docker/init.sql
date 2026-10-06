CREATE TABLE IF NOT EXISTS payments (
    event_id    UUID PRIMARY KEY,            -- idempotency key
    merchant_id VARCHAR(64)    NOT NULL,
    amount      NUMERIC(14, 2) NOT NULL CHECK (amount > 0),
    currency    CHAR(3)        NOT NULL,
    method      VARCHAR(20)    NOT NULL,
    status      VARCHAR(20)    NOT NULL,
    occurred_at TIMESTAMPTZ    NOT NULL,
    stored_at   TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_payments_merchant_occurred ON payments (merchant_id, occurred_at DESC);
