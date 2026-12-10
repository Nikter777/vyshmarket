package wire

import (
	"strings"
	"testing"
)

func TestIdentityAndAmountsAtTheEventBoundary(t *testing.T) {
	id := ID()
	if !ValidID(id) || id == ID() || ValidID(strings.ToUpper(id)) && strings.ToUpper(id) != id {
		t.Fatalf("unexpected generated ID %q", id)
	}
	for _, user := range []string{"", "../a", "-a", "a,b", "a b", "Б", strings.Repeat("x", 65)} {
		if ValidUser(user) {
			t.Errorf("accepted user %q", user)
		}
	}
	for _, user := range []string{"a", "A-10_42", strings.Repeat("x", 64)} {
		if !ValidUser(user) {
			t.Errorf("rejected user %q", user)
		}
	}
	good := PaymentRequested{EventID: id, OrderID: ID(), UserID: "student", Amount: 1}
	for _, tt := range []struct {
		event PaymentRequested
		id    string
		want  bool
	}{
		{good, id, true},
		{good, ID(), false},
		{PaymentRequested{id, good.OrderID, "student", 0}, id, false},
		{PaymentRequested{id, good.OrderID, "student", -1}, id, false},
		{PaymentRequested{id, "bad_id", "student", 1}, id, false},
		{PaymentRequested{id, good.OrderID, "../student", 1}, id, false},
	} {
		if tt.event.Valid(tt.id) != tt.want {
			t.Errorf("validating %+v with message ID %q", tt.event, tt.id)
		}
	}
	for reason, status := range map[string]string{
		Paid: Finished, NoAccount: Cancelled, InsufficientFunds: Cancelled,
	} {
		result := PaymentResult{good, reason}
		if !result.Valid(id) || result.OrderStatus() != status {
			t.Errorf("invalid mapping for %s: %+v", reason, result)
		}
	}
	if (PaymentResult{good, "UNKNOWN"}).Valid(id) {
		t.Fatal("accepted unknown payment result")
	}
}

func TestDescription(t *testing.T) {
	for _, tt := range []struct {
		input string
		want  bool
	}{
		{"  Книга  ", true},
		{" ", false},
		{"первая\nвторая", false},
		{strings.Repeat("ё", 500), true},
		{strings.Repeat("ё", 501), false},
		{"bad\x00", false},
	} {
		value := OrderInput{Description: tt.input}
		if value.NormalizeDescription() != tt.want || (tt.want && value.Description != strings.TrimSpace(tt.input)) {
			t.Errorf("invalid result for %q", tt.input)
		}
	}
}
