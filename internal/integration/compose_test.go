package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"vyshmarket/internal/bus"
	"vyshmarket/internal/wire"
)

type environment struct {
	base, amqp       string
	orders, payments *pgxpool.Pool
	http             *http.Client
}

func TestCompose(t *testing.T) {
	base := os.Getenv("TEST_GATEWAY_URL")
	if base == "" {
		t.Skip("run scripts/compose-test.sh to start PostgreSQL and RabbitMQ")
	}
	e := environment{
		base: base, amqp: os.Getenv("TEST_AMQP_URL"), http: &http.Client{Timeout: 10 * time.Second},
		orders: pool(t, "TEST_ORDERS_DSN"), payments: pool(t, "TEST_PAYMENTS_DSN"),
	}
	t.Run("accounts_orders_and_user_isolation", e.api)
	t.Run("broker_outage_and_persistent_queue", e.brokerRestart)
	t.Run("database_failure_rolls_back_debit_and_pending_inbox_recovers", e.inboxRestart)
	t.Run("delivery_unacked_until_inbox_commit", e.unacknowledged)
	t.Run("outbox_crash_window_and_duplicate_payment_results", e.replays)
	t.Run("parallel_debits_and_topups", e.concurrency)
	t.Run("mandatory_publication_rejects_unroutable_event", e.unroutable)
}

func (e environment) api(t *testing.T) {
	e.want(t, "POST", "/accounts", "alice", "", 201)
	assertCode(t, e.want(t, "POST", "/accounts", "alice", "", 409), "account_exists")
	assertCode(t, e.want(t, "GET", "/accounts/balance", "bob", "", 404), "account_not_found")
	assertCode(t, e.want(t, "GET", "/accounts/balance", "", "", 400), "invalid_user_id")
	e.want(t, "POST", "/accounts/topups", "alice", `{"amount":700}`, 200)
	for _, input := range []string{
		`{"amount":0}`, `{"amount":-1}`, `{"amount":1.5}`, `{"amount":"NaN"}`, `{"amount":9223372036854775808}`, `{"amount":1,"user_id":"bob"}`,
	} {
		e.want(t, "POST", "/accounts/topups", "alice", input, 400)
	}
	e.want(t, "POST", "/orders", "alice", `{"amount":10,"description":"   "}`, 400)
	e.want(t, "POST", "/orders", "alice", `{"amount":10,"description":"ok","user_id":"bob"}`, 400)

	first := e.order(t, "alice", 250)
	e.terminal(t, first, wire.Finished, wire.Paid)
	second := e.order(t, "alice", 451)
	e.terminal(t, second, wire.Cancelled, wire.InsufficientFunds)
	missing := e.order(t, "bob", 10)
	e.terminal(t, missing, wire.Cancelled, wire.NoAccount)
	e.assertBalance(t, "alice", 450)
	e.assertDecisions(t, "alice", 2, 1)
	e.assertDecisions(t, "bob", 1, 0)
	e.want(t, "GET", "/orders/"+first.ID, "bob", "", 404)
	list := decode[[]wire.Order](t, e.want(t, "GET", "/orders", "alice", "", 200))
	if len(list) != 2 || list[0].ID != second.ID || list[1].ID != first.ID {
		t.Fatalf("wrong Alice orders: %+v", list)
	}
	list = decode[[]wire.Order](t, e.want(t, "GET", "/orders", "bob", "", 200))
	if len(list) != 1 || list[0].ID != missing.ID {
		t.Fatalf("wrong Bob orders: %+v", list)
	}

	e.fund(t, "overflow", math.MaxInt64)
	assertCode(t, e.want(t, "POST", "/accounts/topups", "overflow", `{"amount":1}`, 409), "balance_overflow")
	e.assertBalance(t, "overflow", math.MaxInt64)
	t.Log("paid once, insufficient balance, missing account, ownership, and integer overflow verified")
}

func (e environment) brokerRestart(t *testing.T) {
	e.fund(t, "broker", 900)
	compose(t, "stop", "rabbit", "payments")
	order := e.order(t, "broker", 400)
	if current := e.readOrder(t, order); current.Status != wire.New {
		t.Fatalf("order during broker outage: %+v", current)
	}
	request := e.requestEvent(t, order.ID)
	if e.published(t, e.orders, request.EventID) {
		t.Fatal("event was marked sent while broker offline")
	}
	compose(t, "up", "-d", "--wait", "rabbit")
	eventually(t, "broker confirms event while Payments is down", func() bool {
		return e.published(t, e.orders, request.EventID)
	})
	compose(t, "restart", "rabbit")
	compose(t, "up", "-d", "--wait", "rabbit", "payments")
	e.terminal(t, order, wire.Finished, wire.Paid)
	e.assertBalance(t, "broker", 500)
	e.assertDecisions(t, "broker", 1, 1)
	t.Log("NEW survived broker outage and confirmed queued request survived RabbitMQ restart")
}

func (e environment) inboxRestart(t *testing.T) {
	e.fund(t, "inbox", 100)
	e.sql(t, e.payments, `
        CREATE FUNCTION integration_block_result() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected outbox failure'; END $$;
        CREATE TRIGGER integration_block_result BEFORE INSERT ON outbox
        FOR EACH ROW EXECUTE FUNCTION integration_block_result()`)
	order := e.order(t, "inbox", 35)
	request := e.requestEvent(t, order.ID)
	eventually(t, "inbox entry durable", func() bool {
		return e.inboxDisposition(t, request.EventID) == ""
	})
	compose(t, "stop", "payments")
	if e.inboxDisposition(t, request.EventID) != "" {
		t.Fatal("failing Outbox transaction marked Inbox processed")
	}
	e.assertDecisions(t, "inbox", 0, 0)
	var balance int64
	if err := e.payments.QueryRow(t.Context(), "SELECT balance FROM accounts WHERE user_id = 'inbox'").Scan(&balance); err != nil || balance != 100 {
		t.Fatalf("debit was not rolled back: balance=%d err=%v", balance, err)
	}
	e.sql(t, e.payments, "DROP TRIGGER integration_block_result ON outbox; DROP FUNCTION integration_block_result()")
	compose(t, "up", "-d", "--wait", "payments")
	e.terminal(t, order, wire.Finished, wire.Paid)
	e.assertBalance(t, "inbox", 65)
	e.assertDecisions(t, "inbox", 1, 1)
	if e.inboxDisposition(t, request.EventID) != "applied" {
		t.Fatal("inbox recovery did not commit processing")
	}
	t.Log("Outbox write failure rolled back debit and decision; Payments restart processed pending Inbox")
}

func (e environment) unacknowledged(t *testing.T) {
	e.fund(t, "ack", 120)
	e.sql(t, e.payments, `
        CREATE FUNCTION integration_block_inbox() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected inbox failure'; END $$;
        CREATE TRIGGER integration_block_inbox BEFORE INSERT ON inbox
        FOR EACH ROW EXECUTE FUNCTION integration_block_inbox()`)
	order := e.order(t, "ack", 30)
	request := e.requestEvent(t, order.ID)
	eventually(t, "Orders confirms publication", func() bool { return e.published(t, e.orders, request.EventID) })
	eventually(t, "Payments attempted to persist the delivery", func() bool {
		return strings.Contains(compose(t, "logs", "--no-color", "payments"), "injected inbox failure")
	})
	if e.inboxDisposition(t, request.EventID) != "missing" {
		t.Fatal("rejected insert persisted")
	}
	compose(t, "stop", "payments")
	e.sql(t, e.payments, "DROP TRIGGER integration_block_inbox ON inbox; DROP FUNCTION integration_block_inbox()")
	compose(t, "up", "-d", "--wait", "payments")
	e.terminal(t, order, wire.Finished, wire.Paid)
	e.assertBalance(t, "ack", 90)
	e.assertDecisions(t, "ack", 1, 1)
	t.Log("unacknowledged delivery returned after Payments stopped before Inbox commit")
}

func (e environment) replays(t *testing.T) {
	e.fund(t, "replay", 100)
	order := e.order(t, "replay", 40)
	e.terminal(t, order, wire.Finished, wire.Paid)
	req := e.requestEvent(t, order.ID)
	var resultID string
	if err := e.payments.QueryRow(t.Context(), "SELECT result_event_id FROM payment_decisions WHERE order_id = $1", order.ID).Scan(&resultID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "original result Outbox marked published", func() bool { return e.published(t, e.payments, resultID) })
	e.sql(t, e.orders, "UPDATE outbox SET published_at = NULL WHERE event_id = $1", req.EventID)
	e.sql(t, e.payments, "UPDATE outbox SET published_at = NULL WHERE event_id = $1", resultID)
	eventually(t, "both Outboxes republish confirmed events", func() bool {
		return e.published(t, e.orders, req.EventID) && e.published(t, e.payments, resultID)
	})
	e.publish(t, wire.Requests, req.EventID, req)
	req.EventID = wire.ID()
	e.publish(t, wire.Requests, req.EventID, req)
	eventually(t, "new event ID deduplicated by order ID", func() bool {
		return e.inboxDisposition(t, req.EventID) == "duplicate"
	})
	bad := req
	bad.Amount++
	e.publish(t, wire.Requests, bad.EventID, bad)
	eventually(t, "different contents with same event ID quarantined", func() bool {
		return e.rejected(t, e.payments, bad.EventID, "conflicting_event_id")
	})
	bad.EventID = wire.ID()
	e.publish(t, wire.Requests, bad.EventID, bad)
	eventually(t, "different amount for the same order quarantined", func() bool {
		return e.rejected(t, e.payments, bad.EventID, "conflicting_order_id")
	})
	invalidID := wire.ID()
	e.publish(t, wire.Requests, invalidID, json.RawMessage(`{"invalid":true}`))
	eventually(t, "malformed event quarantined", func() bool {
		return e.rejected(t, e.payments, invalidID, "invalid_payment_request")
	})
	result := wire.PaymentResult{PaymentRequested: req, Reason: wire.Paid}
	result.EventID = resultID
	e.publish(t, wire.Results, result.EventID, result)
	result.EventID, result.Reason = wire.ID(), wire.InsufficientFunds
	e.publish(t, wire.Results, result.EventID, result)
	eventually(t, "conflicting result quarantined without rewriting terminal state", func() bool {
		return e.rejected(t, e.orders, result.EventID, "conflicting_terminal_result")
	})
	e.terminal(t, order, wire.Finished, wire.Paid)
	e.assertBalance(t, "replay", 60)
	e.assertDecisions(t, "replay", 1, 1)
	var paidOutbox int
	if err := e.payments.QueryRow(t.Context(), `
        SELECT count(*) FROM outbox WHERE convert_from(payload, 'UTF8')::jsonb->>'order_id' = $1`, order.ID).Scan(&paidOutbox); err != nil || paidOutbox != 1 {
		t.Fatalf("expected one result outbox entry, got %d: %v", paidOutbox, err)
	}
	t.Log("same event, new event for same order, replayed result and poison events verified; exactly one debit and result")
}

func (e environment) concurrency(t *testing.T) {
	const usersOrderCount = 12
	e.fund(t, "racing", 1000)
	lock, err := e.payments.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(t.Context())
	if _, err := lock.Exec(t.Context(), "SELECT balance FROM accounts WHERE user_id = 'racing' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	const topups = 4
	errors := make(chan error, topups)
	for range topups {
		go func() {
			status, body, err := e.call("POST", "/accounts/topups", "racing", `{"amount":7}`)
			if err == nil && status != 200 {
				err = fmt.Errorf("top-up status %d: %s", status, body)
			}
			errors <- err
		}()
	}
	var orders []wire.Order
	for range usersOrderCount {
		orders = append(orders, e.order(t, "racing", 11))
	}
	eventually(t, "top-ups and Inbox workers simultaneously wait for the account row", func() bool {
		var waiting int
		err := e.payments.QueryRow(t.Context(), `
            SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
            AND wait_event_type = 'Lock' AND query LIKE 'SELECT balance FROM accounts WHERE user_id = %'`).Scan(&waiting)
		return err == nil && waiting > topups
	})
	if err := lock.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range topups {
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
	}
	for _, order := range orders {
		e.terminal(t, order, wire.Finished, wire.Paid)
	}
	e.assertBalance(t, "racing", 1000+topups*7-usersOrderCount*11)
	e.assertDecisions(t, "racing", usersOrderCount, usersOrderCount)

	e.fund(t, "scarce", 80)
	orders = nil
	for range 10 {
		orders = append(orders, e.order(t, "scarce", 20))
	}
	paid := 0
	for _, order := range orders {
		var current wire.Order
		eventually(t, "terminal scarce order", func() bool {
			current = e.readOrder(t, order)
			return current.Status != wire.New
		})
		switch {
		case current.Status == wire.Finished && current.PaymentReason == wire.Paid:
			paid++
		case current.Status == wire.Cancelled && current.PaymentReason == wire.InsufficientFunds:
		default:
			t.Fatalf("unexpected order: %+v", current)
		}
	}
	if paid != 4 {
		t.Fatalf("paid %d, expected 4", paid)
	}
	e.assertBalance(t, "scarce", 0)
	e.assertDecisions(t, "scarce", 10, 4)
	t.Log("12 debits + 4 overlapping top-ups gave balance 896; competition over balance 80 paid exactly 4 of 10")
}

func pool(t *testing.T, name string) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(t.Context(), os.Getenv(name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	if err := p.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	return p
}

func compose(t *testing.T, args ...string) string {
	t.Helper()
	command := append([]string{"compose", "-f", "../../docker-compose.yml", "-f", "../../scripts/compose-test.yml"}, args...)
	cmd := exec.CommandContext(t.Context(), "docker", command...)
	body, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %v\n%s", command, err, body)
	}
	return string(body)
}

func (e environment) call(method, path, user, jsonBody string) (int, []byte, error) {
	req, err := http.NewRequest(method, e.base+path, strings.NewReader(jsonBody))
	if err != nil {
		return 0, nil, err
	}
	if user != "" {
		req.Header.Set("X-User-ID", user)
	}
	if jsonBody != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := e.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

func (e environment) want(t *testing.T, method, path, user, body string, status int) []byte {
	t.Helper()
	actual, data, err := e.call(method, path, user, body)
	if err != nil || actual != status {
		t.Fatalf("%s %s [%s]: HTTP %d, want %d, error %v, response %s", method, path, user, actual, status, err, data)
	}
	return data
}

func decode[T any](t *testing.T, data []byte) T {
	t.Helper()
	var value T
	d := json.NewDecoder(bytes.NewReader(data))
	if err := d.Decode(&value); err != nil {
		t.Fatalf("decode response %s: %v", data, err)
	}
	return value
}

func assertCode(t *testing.T, data []byte, want string) {
	t.Helper()
	actual := decode[struct{ Code string }](t, data)
	if actual.Code != want {
		t.Fatalf("code=%q, expected %q", actual.Code, want)
	}
}

func (e environment) fund(t *testing.T, user string, amount int64) {
	t.Helper()
	e.want(t, "POST", "/accounts", user, "", 201)
	e.want(t, "POST", "/accounts/topups", user, fmt.Sprintf(`{"amount":%d}`, amount), 200)
	e.assertBalance(t, user, amount)
}

func (e environment) assertBalance(t *testing.T, user string, want int64) {
	t.Helper()
	account := decode[wire.Account](t, e.want(t, "GET", "/accounts/balance", user, "", 200))
	if account.UserID != user || account.Balance != want {
		t.Fatalf("account %+v, expected balance %d", account, want)
	}
}

func (e environment) assertDecisions(t *testing.T, user string, wantDecisions, wantDebits int) {
	t.Helper()
	var count, debits int
	err := e.payments.QueryRow(t.Context(), `
        SELECT count(*), count(*) FILTER (WHERE reason = 'PAID')
        FROM payment_decisions WHERE user_id = $1`, user).Scan(&count, &debits)
	if err != nil || count != wantDecisions || debits != wantDebits {
		t.Fatalf("%s decisions=%d, debits=%d, expected %d and %d (%v)", user, count, debits, wantDecisions, wantDebits, err)
	}
}

func (e environment) order(t *testing.T, user string, amount int64) wire.Order {
	t.Helper()
	o := decode[wire.Order](t, e.want(t, "POST", "/orders", user, fmt.Sprintf(`{"amount":%d,"description":"Книга"}`, amount), 202))
	if !wire.ValidID(o.ID) || o.UserID != user || o.Amount != amount || o.Status != wire.New || o.Description != "Книга" {
		t.Fatalf("wrong created order: %+v", o)
	}
	return o
}

func (e environment) readOrder(t *testing.T, order wire.Order) wire.Order {
	t.Helper()
	return decode[wire.Order](t, e.want(t, "GET", "/orders/"+order.ID, order.UserID, "", 200))
}

func (e environment) terminal(t *testing.T, order wire.Order, status, reason string) {
	t.Helper()
	eventually(t, "terminal status for "+order.ID, func() bool {
		current := e.readOrder(t, order)
		if current.Status == wire.New {
			return false
		}
		if current.Status != status || current.PaymentReason != reason {
			t.Fatalf("unexpected order outcome %+v, want %s/%s", current, status, reason)
		}
		return true
	})
}

func (e environment) requestEvent(t *testing.T, orderID string) wire.PaymentRequested {
	t.Helper()
	var data []byte
	err := e.orders.QueryRow(t.Context(), `
        SELECT payload FROM outbox WHERE convert_from(payload, 'UTF8')::jsonb->>'order_id' = $1`, orderID).Scan(&data)
	if err != nil {
		t.Fatal(err)
	}
	return decode[wire.PaymentRequested](t, data)
}

func (e environment) publish(t *testing.T, queue, id string, value any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p, err := bus.OpenPublisher(ctx, e.brokerAddress(t), queue)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, bus.Message{ID: id, Body: data}); err != nil {
		t.Fatal(err)
	}
}

func (e environment) brokerAddress(t *testing.T) string {
	t.Helper()
	address, err := url.Parse(e.amqp)
	if err != nil {
		t.Fatal(err)
	}
	address.Host = strings.TrimSpace(compose(t, "port", "rabbit", "5672"))
	return address.String()
}

func (e environment) unroutable(t *testing.T) {
	const queue = "integration.unroutable"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	address := e.brokerAddress(t)
	publisher, err := bus.OpenPublisher(ctx, address, queue)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()
	conn, err := amqp.Dial(address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(ctx, bus.Message{ID: wire.ID(), Body: []byte("{}")}); err == nil ||
		!strings.Contains(err.Error(), "unroutable") {
		t.Fatalf("mandatory publisher accepted an unroutable message: %v", err)
	}
}

func (e environment) sql(t *testing.T, db *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

func (e environment) published(t *testing.T, db *pgxpool.Pool, id string) bool {
	t.Helper()
	var result bool
	err := db.QueryRow(t.Context(), "SELECT published_at IS NOT NULL FROM outbox WHERE event_id = $1", id).Scan(&result)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (e environment) inboxDisposition(t *testing.T, id string) string {
	t.Helper()
	var disposition string
	err := e.payments.QueryRow(t.Context(), "SELECT COALESCE((SELECT disposition FROM inbox WHERE event_id = $1), 'missing')", id).Scan(&disposition)
	if err != nil {
		t.Fatal(err)
	}
	return disposition
}

func (e environment) rejected(t *testing.T, db *pgxpool.Pool, id, reason string) bool {
	t.Helper()
	var exists bool
	err := db.QueryRow(t.Context(), "SELECT EXISTS(SELECT 1 FROM rejected_messages WHERE event_id = $1 AND reason = $2)", id, reason).Scan(&exists)
	if err != nil {
		t.Fatal(err)
	}
	return exists
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
