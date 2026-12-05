package pgmigrate_test

import (
	"os"
	"strings"
	"testing"
)

// CHAOS-14922: the read of the ask_dev grants that revision 0171 copied (census/grant_copy_rows_read.sql) is one gated,
// read-only transaction. TestGrantCopyRowsReadProofs (integration) runs it on synthetic rows after the real 0171.

const copiedRowsCap = "33554432"

var copiedRowsNames = []string{"stmt0", "stmt1", "stmt2", "stmt3", "stmt4", "stmt5"}

func copiedRowsText(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("census/grant_copy_rows_read.sql")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// copiedRowsStatements splits the read at its "-- stmtN" comments, as the census cell does.
func copiedRowsStatements(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	name := ""
	var body []string
	flush := func() {
		if name != "" {
			out[name] = strings.TrimSpace(strings.Join(body, "\n"))
		}
		name, body = "", nil
	}
	for _, line := range strings.Split(copiedRowsText(t), "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "-- stmt"):
			flush()
			name = strings.Fields(strings.TrimPrefix(trimmed, "-- "))[0]
		case trimmed == "ROLLBACK;" || strings.HasPrefix(trimmed, "BEGIN"):
			flush()
		case strings.HasPrefix(trimmed, "--"):
		case name != "":
			body = append(body, line)
		}
	}
	flush()
	return out
}

func TestGrantCopyRowsReadIsOneGatedReadOnlyTransaction(t *testing.T) {
	raw := copiedRowsText(t)
	statements := copiedRowsStatements(t)
	if len(statements) != len(copiedRowsNames) {
		t.Fatalf("the read holds %d statements, want %v", len(statements), copiedRowsNames)
	}
	for _, name := range copiedRowsNames {
		text := statements[name]
		if strings.Count(text, copiedRowsCap) != 1 || !strings.Contains(text, "('STOP-COST-GATE "+name+" bytes=' || s.sz::text)::int") {
			t.Errorf("%s holds no single cost gate with the measured size in its STOP text", name)
		}
		if !strings.Contains(text, " AS line") {
			t.Errorf("%s prints no line column", name)
		}
	}
	for _, name := range []string{"stmt3", "stmt4", "stmt5"} {
		text := statements[name]
		if !strings.Contains(text, "d.revision = '0171'") || !strings.Contains(text, "('STOP-G "+name+" t_rows=' || c.n)::int") {
			t.Errorf("%s does not read the copy time from the 0171 ledger row with its own stop", name)
		}
	}
	for _, pair := range []struct{ marker, a, b string }{
		{"a.cfg = l.cfg", "stmt2", "stmt5"},
		{"lic.updated_at = t.applied_at", "stmt3", "stmt5"},
		{"b.updated_at = t.applied_at", "stmt4", "stmt5"},
	} {
		if !strings.Contains(statements[pair.a], pair.marker) || !strings.Contains(statements[pair.b], pair.marker) {
			t.Errorf("%s and %s do not both hold the copy match %q", pair.a, pair.b, pair.marker)
		}
	}
	if !strings.Contains(raw, "\nBEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n") || !strings.HasSuffix(raw, "\nROLLBACK;\n") {
		t.Error("the read is not one read-only transaction that ends ROLLBACK")
	}
	if strings.Contains(raw, "::jsonb") {
		t.Error("the read casts to jsonb; a stored NUL escape would print row text")
	}
	for _, line := range strings.Split(raw, "\n") {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(line)), "SET ") {
			t.Errorf("the read holds a SET statement: %q", line)
		}
	}
}
