package goapiproof

import (
	"strings"
	"testing"
)

func TestGoServedLedgerRefusesAllZeroTwoPlaneSHA(t *testing.T) {
	raw := `{"deletion_error_message":"{operation} moved","entries":[{"operation":"opA","two_plane_ops_sha":"` +
		strings.Repeat("0", 40) +
		`","guards":[{"file":"internal/goapiproof/goonly_test.go","test":"TestX"}]}]}`
	if _, err := ParseGoServedLedger([]byte(raw)); err == nil {
		t.Fatal("a ledger with an all-zero two_plane_ops_sha parsed")
	}
}
