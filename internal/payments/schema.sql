CREATE TABLE IF NOT EXISTS accounts (
    user_id text PRIMARY KEY,
    balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS inbox (
    event_id text PRIMARY KEY,
    order_id text NOT NULL,
    user_id text NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    processed_at timestamptz,
    disposition text NOT NULL DEFAULT '',
    CHECK (
        (processed_at IS NULL AND disposition = '') OR
        (processed_at IS NOT NULL AND disposition IN ('applied', 'duplicate', 'rejected'))
    )
);
CREATE INDEX IF NOT EXISTS inbox_pending ON inbox (received_at, event_id) WHERE processed_at IS NULL;

CREATE TABLE IF NOT EXISTS payment_decisions (
    order_id text PRIMARY KEY,
    user_id text NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    reason text NOT NULL CHECK (reason IN ('PAID', 'NO_ACCOUNT', 'INSUFFICIENT_FUNDS')),
    result_event_id text NOT NULL UNIQUE REFERENCES outbox(event_id) DEFERRABLE INITIALLY DEFERRED,
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
