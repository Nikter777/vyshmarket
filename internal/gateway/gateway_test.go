package gateway

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGatewayKeepsAPIPathMethodAndIdentity(t *testing.T) {
	upstream := func(service string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, "%s %s %s %s", service, r.Method, r.URL.RequestURI(), r.Header.Get("X-User-ID"))
		}))
	}
	orders := upstream("orders")
	defer orders.Close()
	payments := upstream("payments")
	defer payments.Close()

	gw, err := New(orders.URL, payments.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ method, path, text string }{
		{"GET", "/orders", "orders GET /orders alice"},
		{"GET", "/orders/id?q=1", "orders GET /orders/id?q=1 alice"},
		{"POST", "/accounts", "payments POST /accounts alice"},
		{"POST", "/accounts/topups", "payments POST /accounts/topups alice"},
	} {
		req := httptest.NewRequest(tt.method, tt.path, nil)
		req.Header.Set("X-User-ID", "alice")
		out := httptest.NewRecorder()
		gw.ServeHTTP(out, req)
		if out.Code != 200 || out.Body.String() != tt.text {
			t.Errorf("response for %s: %d %s", tt.path, out.Code, out.Body)
		}
	}
	for _, path := range []string{"/internal/outbox", "/orders-evil"} {
		out := httptest.NewRecorder()
		gw.ServeHTTP(out, httptest.NewRequest("GET", path, nil))
		if out.Code != 404 {
			t.Errorf("unexpected route %s status %d", path, out.Code)
		}
	}
	payments.Close()
	out := httptest.NewRecorder()
	gw.ServeHTTP(out, httptest.NewRequest("GET", "/accounts/balance", nil))
	if out.Code != 502 || !strings.Contains(out.Body.String(), "service_unavailable") {
		t.Fatalf("unavailable service: %d %s", out.Code, out.Body)
	}
	if _, err := New("file:///data", orders.URL); err == nil {
		t.Error("accepted a non-HTTP upstream")
	}
}
