package orders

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
	mux.HandleFunc("POST /orders", httpapi.User(s.createHTTP))
	mux.HandleFunc("GET /orders", httpapi.User(s.listHTTP))
	mux.HandleFunc("GET /orders/{id}", httpapi.User(s.getHTTP))
	return mux
}

func (s *Service) createHTTP(w http.ResponseWriter, r *http.Request, user string) {
	var input wire.OrderInput
	if !httpapi.Decode(w, r, &input) {
		return
	}
	if input.Amount <= 0 {
		httpapi.Fail(w, http.StatusBadRequest, "invalid_amount", "Сумма должна быть положительным целым числом.")
		return
	}
	if !input.NormalizeDescription() {
		httpapi.Fail(w, http.StatusBadRequest, "invalid_description", "Укажите описание из 1–500 символов без управляющих символов.")
		return
	}
	order, err := s.create(r.Context(), user, input)
	if err != nil {
		httpapi.DatabaseError(w, err)
		return
	}
	w.Header().Set("Location", "/orders/"+order.ID)
	httpapi.JSON(w, http.StatusAccepted, order)
}

func (s *Service) listHTTP(w http.ResponseWriter, r *http.Request, user string) {
	orders, err := s.list(r.Context(), user)
	if err != nil {
		httpapi.DatabaseError(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, orders)
}

func (s *Service) getHTTP(w http.ResponseWriter, r *http.Request, user string) {
	id := r.PathValue("id")
	if !wire.ValidID(id) {
		httpapi.Fail(w, http.StatusBadRequest, "invalid_order_id", "Некорректный идентификатор заказа.")
		return
	}
	order, err := s.get(r.Context(), user, id)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		httpapi.Fail(w, http.StatusNotFound, "order_not_found", "Заказ не найден.")
	case err != nil:
		httpapi.DatabaseError(w, err)
	default:
		httpapi.JSON(w, http.StatusOK, order)
	}
}
