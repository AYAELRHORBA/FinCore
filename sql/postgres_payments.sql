-- Payment system simulated in a local PostgreSQL database.
CREATE TABLE IF NOT EXISTS payments (
    payment_id      TEXT PRIMARY KEY,
    merchant_id     TEXT NOT NULL,
    payment_date    TIMESTAMPTZ NOT NULL,
    amount          NUMERIC(18, 2) NOT NULL,
    currency        TEXT NOT NULL,
    payment_status  TEXT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

-- Serves the incremental extract, which reads in (updated_at, payment_id) order.
CREATE INDEX IF NOT EXISTS payments_cursor_idx ON payments (updated_at, payment_id);
