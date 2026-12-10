package payments

import (
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"vyshmarket/internal/httpapi"
	"vyshmarket/internal/wire"
)

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", httpapi.Health)
	mux.HandleFunc("POST /accounts", httpapi.User(s.createHTTP))
	mux.HandleFunc("GET /accounts/balance", httpapi.User(s.balanceHTTP))
	mux.HandleFunc("POST /accounts/topups", httpapi.User(s.topupHTTP))
	return mux
}

func (s *Service) createHTTP(w http.ResponseWriter, r *http.Request, user string) {
	account, err := s.create(r.Context(), user)
	if errors.Is(err, errAccountExists) {
		httpapi.Fail(w, http.StatusConflict, "account_exists", "У пользователя уже есть счёт.")
		return
	}
	respondAccount(w, account, http.StatusCreated, err)
}

func (s *Service) balanceHTTP(w http.ResponseWriter, r *http.Request, user string) {
	account, err := s.balance(r.Context(), user)
	respondAccount(w, account, http.StatusOK, err)
}

func (s *Service) topupHTTP(w http.ResponseWriter, r *http.Request, user string) {
	var input wire.AmountInput
	if !httpapi.Decode(w, r, &input) {
		return
	}
	if input.Amount <= 0 {
		httpapi.Fail(w, http.StatusBadRequest, "invalid_amount", "Сумма должна быть положительным целым числом.")
		return
	}
	account, err := s.topup(r.Context(), user, input.Amount)
	respondAccount(w, account, http.StatusOK, err)
}

func respondAccount(w http.ResponseWriter, account wire.Account, status int, err error) {
	switch {
	case errors.Is(err, errOverflow):
		httpapi.Fail(w, http.StatusConflict, "balance_overflow", "Пополнение превысит допустимый баланс.")
	case errors.Is(err, pgx.ErrNoRows):
		httpapi.Fail(w, http.StatusNotFound, "account_not_found", "Счёт пользователя не найден.")
	case err != nil:
		httpapi.DatabaseError(w, err)
	default:
		httpapi.JSON(w, status, account)
	}
}
