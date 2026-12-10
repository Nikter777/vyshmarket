CREATE TABLE IF NOT EXISTS orders (
    id text PRIMARY KEY,
    user_id text NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    description text NOT NULL CHECK (char_length(btrim(description)) BETWEEN 1 AND 500),
    status text NOT NULL DEFAULT 'NEW',
    payment_reason text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (status = 'NEW' AND payment_reason = '') OR
        (status = 'FINISHED' AND payment_reason = 'PAID') OR
        (status = 'CANCELLED' AND payment_reason IN ('NO_ACCOUNT', 'INSUFFICIENT_FUNDS'))
    )
);
CREATE INDEX IF NOT EXISTS orders_by_user ON orders (user_id, created_at DESC, id);
