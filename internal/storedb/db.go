package storedb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/wire"
)

const sharedSchema = `
CREATE TABLE IF NOT EXISTS outbox (
    event_id text PRIMARY KEY,
    payload bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (created_at, event_id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS rejected_messages (
    fingerprint text PRIMARY KEY,
    source text NOT NULL,
    event_id text NOT NULL,
    payload bytea NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
`

func Migrate(ctx context.Context, db *pgxpool.Pool, schema string) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(473921)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, sharedSchema+schema)
		return err
	})
}

func Enqueue(ctx context.Context, tx pgx.Tx, id string, event any) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode outbox event: %w", err)
	}
	_, err = tx.Exec(ctx, "INSERT INTO outbox (event_id, payload) VALUES ($1, $2)", id, payload)
	return err
}

type Executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func Reject(ctx context.Context, db Executor, source, id string, payload []byte, reason string) error {
	hash := sha256.New()
	fmt.Fprintf(hash, "%q:%q:", source, id)
	hash.Write(payload)
	_, err := db.Exec(ctx, `
        INSERT INTO rejected_messages (fingerprint, source, event_id, payload, reason)
        VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`,
		hex.EncodeToString(hash.Sum(nil)), source, sanitizedID(id), append([]byte{}, payload[:min(len(payload), wire.MaxEventBytes)]...), reason)
	return err
}

func sanitizedID(id string) string {
	if wire.ValidID(id) {
		return id
	}
	return ""
}
