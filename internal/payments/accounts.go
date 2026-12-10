package payments

import (
	"context"
	_ "embed"
	"errors"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/wire"
)

//go:embed schema.sql
var Schema string

var (
	errAccountExists = errors.New("account exists")
	errOverflow      = errors.New("balance would overflow")
)

type Service struct {
	db *pgxpool.Pool
}

func New(db *pgxpool.Pool) *Service { return &Service{db: db} }

func (s *Service) create(ctx context.Context, user string) (wire.Account, error) {
	account := wire.Account{UserID: user}
	tag, err := s.db.Exec(ctx, "INSERT INTO accounts (user_id) VALUES ($1) ON CONFLICT DO NOTHING", user)
	if err == nil && tag.RowsAffected() == 0 {
		err = errAccountExists
	}
	return account, err
}

func (s *Service) balance(ctx context.Context, user string) (wire.Account, error) {
	account := wire.Account{UserID: user}
	err := s.db.QueryRow(ctx, "SELECT balance FROM accounts WHERE user_id = $1", user).Scan(&account.Balance)
	return account, err
}

func (s *Service) topup(ctx context.Context, user string, amount int64) (wire.Account, error) {
	account := wire.Account{UserID: user}
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		balance, err := lockBalance(ctx, tx, user)
		if err != nil {
			return err
		}
		if balance > math.MaxInt64-amount {
			return errOverflow
		}
		account.Balance = balance + amount
		return setBalance(ctx, tx, user, account.Balance)
	})
	return account, err
}

func lockBalance(ctx context.Context, tx pgx.Tx, user string) (int64, error) {
	var balance int64
	err := tx.QueryRow(ctx, "SELECT balance FROM accounts WHERE user_id = $1 FOR UPDATE", user).Scan(&balance)
	return balance, err
}

func setBalance(ctx context.Context, tx pgx.Tx, user string, balance int64) error {
	_, err := tx.Exec(ctx, "UPDATE accounts SET balance = $2 WHERE user_id = $1", user, balance)
	return err
}
