package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/bus"
	"vyshmarket/internal/worker"
)

func Run(ctx context.Context, db *pgxpool.Pool, address, queue string) {
	for ctx.Err() == nil {
		err := relaySession(ctx, db, address, queue)
		if ctx.Err() == nil {
			slog.Warn("outbox will retry", "queue", queue, "error", err)
			worker.Wait(ctx, time.Second)
		}
	}
}

func relaySession(ctx context.Context, db *pgxpool.Pool, address, queue string) error {
	p, err := bus.OpenPublisher(ctx, address, queue)
	if err != nil {
		return err
	}
	defer p.Close()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		sent, err := publishNext(attempt, db, p)
		cancel()
		if err != nil {
			return err
		}
		if !sent {
			worker.Wait(ctx, 100*time.Millisecond)
		}
	}
	return ctx.Err()
}

func publishNext(ctx context.Context, db *pgxpool.Pool, p *bus.Publisher) (bool, error) {
	sent := false
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		var msg bus.Message
		err := tx.QueryRow(ctx, `
            SELECT event_id, payload FROM outbox WHERE published_at IS NULL
            ORDER BY created_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&msg.ID, &msg.Body)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		publishCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = p.Publish(publishCtx, msg)
		cancel()
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE outbox SET published_at = clock_timestamp() WHERE event_id = $1", msg.ID)
		sent = err == nil
		return err
	})
	return sent, err
}
