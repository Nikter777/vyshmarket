package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"vyshmarket/internal/wire"
)

func TestDecodeBody(t *testing.T) {
	for _, tt := range []struct {
		body, contentType string
		status            int
		amount            int64
	}{
		{`{"amount":9223372036854775807}`, "application/json; charset=utf-8", 200, 9223372036854775807},
		{`{"amount":1}`, "text/plain", 415, 0},
		{`{"amount":1} {"amount":2}`, "application/json", 400, 0},
		{`{"amount":1,"user_id":"a"}`, "application/json", 400, 0},
		{`{"amount":9223372036854775808}`, "application/json", 400, 0},
		{`{"amount":1.2}`, "application/json", 400, 0},
		{`{"amount":1}` + strings.Repeat(" ", 8192), "application/json", 413, 0},
	} {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tt.body))
		req.Header.Set("Content-Type", tt.contentType)
		out := httptest.NewRecorder()
		var result wire.AmountInput
		ok := Decode(out, req, &result)
		if out.Code != tt.status || ok != (tt.status == 200) || (ok && result.Amount != tt.amount) {
			t.Errorf("decode %.40q: ok=%v status=%d amount=%d", tt.body, ok, out.Code, result.Amount)
		}
	}
}

func TestUserRejectsMissingRepeatedAndMalformedIdentity(t *testing.T) {
	handler := User(func(w http.ResponseWriter, _ *http.Request, user string) {
		JSON(w, http.StatusOK, map[string]string{"seen": user})
	})
	for _, values := range [][]string{nil, {"alice", "bob"}, {"alice,bob"}, {"../alice"}} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		for _, user := range values {
			req.Header.Add("X-User-ID", user)
		}
		out := httptest.NewRecorder()
		handler(out, req)
		if out.Code != 400 || !strings.Contains(out.Body.String(), "invalid_user_id") {
			t.Errorf("headers %q returned %d %s", values, out.Code, out.Body)
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/?user_id=bob", nil)
	req.Header.Set("X-User-ID", "alice")
	out := httptest.NewRecorder()
	handler(out, req)
	if out.Code != 200 || !strings.Contains(out.Body.String(), "alice") {
		t.Fatalf("valid header: %d %s", out.Code, out.Body)
	}
}
