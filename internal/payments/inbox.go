package payments

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"vyshmarket/internal/bus"
	"vyshmarket/internal/storedb"
	"vyshmarket/internal/wire"
)

func (s *Service) AcceptRequest(ctx context.Context, msg bus.Message) error {
	event, err := bus.Decode[wire.PaymentRequested](msg.Body)
	if err != nil || !event.Valid(msg.ID) {
		return storedb.Reject(ctx, s.db, wire.Requests, msg.ID, msg.Body, "invalid_payment_request")
	}
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
            INSERT INTO inbox (event_id, order_id, user_id, amount)
            VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, event.EventID, event.OrderID, event.UserID, event.Amount)
		if err != nil || tag.RowsAffected() == 1 {
			return err
		}
		var original wire.PaymentRequested
		err = tx.QueryRow(ctx, "SELECT order_id, user_id, amount FROM inbox WHERE event_id = $1", event.EventID).
			Scan(&original.OrderID, &original.UserID, &original.Amount)
		if err != nil {
			return err
		}
		original.EventID = event.EventID
		if event != original {
			return storedb.Reject(ctx, tx, wire.Requests, msg.ID, msg.Body, "conflicting_event_id")
		}
		return nil
	})
}

func (s *Service) ProcessInbox(ctx context.Context) (bool, error) {
	processed := false
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var event wire.PaymentRequested
		err := tx.QueryRow(ctx, `
            SELECT event_id, order_id, user_id, amount FROM inbox WHERE processed_at IS NULL
            ORDER BY received_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED`).
			Scan(&event.EventID, &event.OrderID, &event.UserID, &event.Amount)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		disposition, err := s.decide(ctx, tx, event)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE inbox SET processed_at = clock_timestamp(), disposition = $2 WHERE event_id = $1",
			event.EventID, disposition)
		processed = err == nil
		return err
	})
	return processed, err
}

func (s *Service) decide(ctx context.Context, tx pgx.Tx, event wire.PaymentRequested) (string, error) {
	result := wire.PaymentResult{PaymentRequested: event, Reason: wire.NoAccount}
	result.EventID = wire.ID()
	tag, err := tx.Exec(ctx, `
        INSERT INTO payment_decisions (order_id, user_id, amount, reason, result_event_id)
        VALUES ($1, $2, $3, $4, $5) ON CONFLICT (order_id) DO NOTHING`,
		event.OrderID, event.UserID, event.Amount, result.Reason, result.EventID)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return duplicateOrder(ctx, tx, event)
	}
	result.Reason, err = debit(ctx, tx, event)
	if err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, "UPDATE payment_decisions SET reason = $2 WHERE order_id = $1", event.OrderID, result.Reason); err != nil {
		return "", err
	}
	return "applied", storedb.Enqueue(ctx, tx, result.EventID, result)
}

func duplicateOrder(ctx context.Context, tx pgx.Tx, event wire.PaymentRequested) (string, error) {
	var user string
	var amount int64
	err := tx.QueryRow(ctx, "SELECT user_id, amount FROM payment_decisions WHERE order_id = $1", event.OrderID).Scan(&user, &amount)
	if err != nil {
		return "", err
	}
	if user == event.UserID && amount == event.Amount {
		return "duplicate", nil
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return "", err
	}
	return "rejected", storedb.Reject(ctx, tx, wire.Requests, event.EventID, payload, "conflicting_order_id")
}

func debit(ctx context.Context, tx pgx.Tx, event wire.PaymentRequested) (string, error) {
	balance, err := lockBalance(ctx, tx, event.UserID)
	if errors.Is(err, pgx.ErrNoRows) {
		return wire.NoAccount, nil
	}
	if err != nil {
		return "", err
	}
	if balance < event.Amount {
		return wire.InsufficientFunds, nil
	}
	return wire.Paid, setBalance(ctx, tx, event.UserID, balance-event.Amount)
}
