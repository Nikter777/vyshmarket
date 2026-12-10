package orders

import (
	"context"
	_ "embed"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/bus"
	"vyshmarket/internal/storedb"
	"vyshmarket/internal/wire"
)

//go:embed schema.sql
var Schema string

type Service struct {
	db *pgxpool.Pool
}

func New(db *pgxpool.Pool) *Service { return &Service{db: db} }

const columns = "id, user_id, amount, description, status, payment_reason, created_at"

func (s *Service) create(ctx context.Context, user string, input wire.OrderInput) (wire.Order, error) {
	event := wire.PaymentRequested{EventID: wire.ID(), OrderID: wire.ID(), UserID: user, Amount: input.Amount}
	var order wire.Order
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `
            INSERT INTO orders (id, user_id, amount, description)
            VALUES ($1, $2, $3, $4) RETURNING `+columns, event.OrderID, user, input.Amount, input.Description)
		var err error
		order, err = scanOrder(row)
		if err != nil {
			return err
		}
		return storedb.Enqueue(ctx, tx, event.EventID, event)
	})
	return order, err
}

func (s *Service) get(ctx context.Context, user, id string) (wire.Order, error) {
	return scanOrder(s.db.QueryRow(ctx, "SELECT "+columns+" FROM orders WHERE user_id = $1 AND id = $2", user, id))
}

func (s *Service) list(ctx context.Context, user string) ([]wire.Order, error) {
	rows, err := s.db.Query(ctx, "SELECT "+columns+" FROM orders WHERE user_id = $1 ORDER BY created_at DESC, id", user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]wire.Order, 0)
	for rows.Next() {
		order, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, order)
	}
	return result, rows.Err()
}

func scanOrder(row pgx.Row) (wire.Order, error) {
	var o wire.Order
	err := row.Scan(&o.ID, &o.UserID, &o.Amount, &o.Description, &o.Status, &o.PaymentReason, &o.CreatedAt)
	return o, err
}

func (s *Service) AcceptResult(ctx context.Context, msg bus.Message) error {
	event, err := bus.Decode[wire.PaymentResult](msg.Body)
	if err != nil || !event.Valid(msg.ID) {
		return storedb.Reject(ctx, s.db, wire.Results, msg.ID, msg.Body, "invalid_payment_result")
	}
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		order, err := scanOrder(tx.QueryRow(ctx, "SELECT "+columns+" FROM orders WHERE id = $1 FOR UPDATE", event.OrderID))
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && (order.UserID != event.UserID || order.Amount != event.Amount)) {
			return storedb.Reject(ctx, tx, wire.Results, msg.ID, msg.Body, "result_does_not_match_order")
		}
		if err != nil {
			return err
		}
		if order.Status != wire.New {
			if order.PaymentReason == event.Reason {
				return nil
			}
			return storedb.Reject(ctx, tx, wire.Results, msg.ID, msg.Body, "conflicting_terminal_result")
		}
		_, err = tx.Exec(ctx, "UPDATE orders SET status = $2, payment_reason = $3 WHERE id = $1",
			order.ID, event.OrderStatus(), event.Reason)
		return err
	})
}
