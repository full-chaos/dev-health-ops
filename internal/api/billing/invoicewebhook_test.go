package billing

import (
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// TestInvoiceStatusFollows pins the forward-only status rule.
func TestInvoiceStatusFollows(t *testing.T) {
	cases := []struct {
		stored, status string
		want           bool
	}{
		{"draft", "open", true}, {"open", "draft", false}, {"open", "payment_failed", true}, {"payment_failed", "open", false}, {"payment_failed", "payment_failed", true}, {"payment_failed", "paid", true},
		{"open", "paid", true}, {"paid", "open", false}, {"paid", "paid", true}, {"paid", "void", false},
		{"void", "paid", false}, {"void", "void", true}, {"uncollectible", "paid", true}, {"paid", "uncollectible", false},
		{"uncollectible", "open", false}, {"draft", "draft", true},
	}
	for _, c := range cases {
		if got := invoiceStatusFollows(c.stored, c.status); got != c.want {
			t.Errorf("%s -> %s: got %t, want %t", c.stored, c.status, got, c.want)
		}
	}
}

// TestInvoiceAmountsFitTheBigintColumns pins the refusal bound at the
// bigint columns (CHAOS-6613): values past int32 are kept as sent, a value
// past int64 on any invoice or line field is named, and intField reads it
// as its fallback, never as another number.
func TestInvoiceAmountsFitTheBigintColumns(t *testing.T) {
	cases := []struct {
		name, invoice, wantField string
		wantDue                  int64
	}{
		{"int32 max", `{"amount_due": 2147483647, "lines": [{"amount": -2147483648, "quantity": 1}]}`, "", 2147483647},
		{"past int32", `{"amount_due": 2147483648, "amount_paid": 3000000001, "amount_remaining": 2147483648, "attempt_count": 2147483648,
			"lines": [{"amount": -2147483649, "quantity": 4294967296}]}`, "", 2147483648},
		{"int64 bounds", `{"amount_due": 9223372036854775807, "lines": [{"amount": -9223372036854775808, "quantity": 9223372036854775807}]}`, "", 9223372036854775807},
		{"amount_due past int64", `{"amount_due": 9223372036854775808, "lines": []}`, "amount_due", 0},
		{"attempt_count past int64", `{"amount_due": 1, "attempt_count": 9223372036854775808, "lines": []}`, "attempt_count", 1},
		{"line amount below int64", `{"amount_due": 1, "lines": [{"amount": -9223372036854775809, "quantity": 1}]}`, "lines.amount", 1},
		{"line quantity past int64", `{"amount_due": 1, "lines": [{"amount": 1, "quantity": 9223372036854775808}]}`, "lines.quantity", 1},
	}
	for _, c := range cases {
		invoice, err := pyjson.DecodeString(c.invoice)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		var lines []pyjson.Value
		if list, ok := attr(invoice, "lines", nil).([]pyjson.Value); ok {
			lines = list
		}
		if got := invoiceAmountsFit(invoice, lines); got != c.wantField {
			t.Errorf("%s: invoiceAmountsFit = %q, want %q", c.name, got, c.wantField)
		}
		if got := intField(invoice, "amount_due", 0); got != c.wantDue {
			t.Errorf("%s: intField(amount_due) = %d, want %d", c.name, got, c.wantDue)
		}
	}
}
