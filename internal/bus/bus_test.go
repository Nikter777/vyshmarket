package bus

import (
	"encoding/json"
	"strings"
	"testing"

	"vyshmarket/internal/wire"
)

func TestDecodeEvent(t *testing.T) {
	request := wire.PaymentRequested{EventID: wire.ID(), OrderID: wire.ID(), UserID: "alice", Amount: 5}
	want := wire.PaymentResult{PaymentRequested: request, Reason: wire.Paid}
	encoded, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode[wire.PaymentResult](encoded)
	if err != nil || got != want {
		t.Fatalf("decoded %+v: %v", got, err)
	}
	for _, payload := range []string{
		`{"amount":1.5}`, `{"amount":9223372036854775808}`, `{"amount":"5"}`,
		`{"admin":true}`, `{} {}`, "", strings.Repeat(" ", wire.MaxEventBytes+1),
	} {
		if _, err := Decode[wire.PaymentRequested]([]byte(payload)); err == nil {
			t.Errorf("accepted invalid payload %.48q", payload)
		}
	}
}
