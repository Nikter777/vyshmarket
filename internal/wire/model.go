package wire

import (
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	Requests = "payment.requests"
	Results  = "payment.results"

	New       = "NEW"
	Finished  = "FINISHED"
	Cancelled = "CANCELLED"

	Paid              = "PAID"
	NoAccount         = "NO_ACCOUNT"
	InsufficientFunds = "INSUFFICIENT_FUNDS"

	MaxEventBytes = 4096
)

var (
	userID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
	id     = regexp.MustCompile(`^[a-f0-9]{32}$`)
)

func ValidUser(value string) bool { return userID.MatchString(value) }
func ValidID(value string) bool   { return id.MatchString(value) }

func ID() string {
	var data [16]byte
	rand.Read(data[:])
	return hex.EncodeToString(data[:])
}

type AmountInput struct {
	Amount int64 `json:"amount"`
}

type OrderInput struct {
	AmountInput
	Description string `json:"description"`
}

func (i *OrderInput) NormalizeDescription() bool {
	i.Description = strings.TrimSpace(i.Description)
	return i.Description != "" && utf8.ValidString(i.Description) &&
		utf8.RuneCountInString(i.Description) <= 500 && strings.IndexFunc(i.Description, unicode.IsControl) < 0
}

type Account struct {
	UserID  string `json:"user_id"`
	Balance int64  `json:"balance"`
}

type Order struct {
	ID            string    `json:"id"`
	UserID        string    `json:"user_id"`
	Amount        int64     `json:"amount"`
	Description   string    `json:"description"`
	Status        string    `json:"status"`
	PaymentReason string    `json:"payment_reason,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

type PaymentRequested struct {
	EventID string `json:"event_id"`
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}

func (e PaymentRequested) Valid(messageID string) bool {
	return e.EventID == messageID && ValidID(e.EventID) && ValidID(e.OrderID) &&
		ValidUser(e.UserID) && e.Amount > 0
}

type PaymentResult struct {
	PaymentRequested
	Reason string `json:"reason"`
}

func (e PaymentResult) Valid(messageID string) bool {
	return e.PaymentRequested.Valid(messageID) &&
		(e.Reason == Paid || e.Reason == NoAccount || e.Reason == InsufficientFunds)
}

func (e PaymentResult) OrderStatus() string {
	if e.Reason == Paid {
		return Finished
	}
	return Cancelled
}
