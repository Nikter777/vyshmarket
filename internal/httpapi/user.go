package httpapi

import (
	"net/http"

	"vyshmarket/internal/wire"
)

func User(handler func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values("X-User-ID")
		if len(values) != 1 || !wire.ValidUser(values[0]) {
			Fail(w, http.StatusBadRequest, "invalid_user_id", "Передайте один допустимый X-User-ID.")
			return
		}
		handler(w, r, values[0])
	}
}
