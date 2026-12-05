package pgmigrate_test

import (
	"os"
	"strings"
	"testing"
)

// CHAOS-14922: the read of the organizations whose MCP right exists only as ask_dev (census/mcp_right_only_as_ask_dev.sql)
// classifies with the census text and is one gated, read-only transaction. TestMCPRightOnlyAsAskDevProofs (integration) runs it.

const (
	mcpOnlySpanFirst = "flags AS MATERIALIZED ("
	mcpOnlySpanLast  = "  FROM tr t)"
)

var mcpOnlyNames = []string{"stmt0", "stmt1", "stmt2"}

func mcpOnlyRead(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// mcpOnlySpan is the classification CTE chain of a census-shaped file: from the flags CTE to the end of cls, held once.
func mcpOnlySpan(t *testing.T, path, text string) string {
	t.Helper()
	lines := strings.Split(text, "\n")
	first, last := -1, -1
	for i, line := range lines {
		switch line {
		case mcpOnlySpanFirst:
			if first >= 0 {
				t.Fatalf("%s holds %q twice", path, mcpOnlySpanFirst)
			}
			first = i
		case mcpOnlySpanLast:
			if last >= 0 {
				t.Fatalf("%s holds %q twice", path, mcpOnlySpanLast)
			}
			last = i
		}
	}
	if first < 0 || last <= first {
		t.Fatalf("%s holds no classification text (%d, %d)", path, first, last)
	}
	return strings.Join(lines[first:last+1], "\n")
}

// mcpOnlyStatements splits the read at its "-- stmtN" comments, as the census cell does.
func mcpOnlyStatements(t *testing.T) map[string]string {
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
	for _, line := range strings.Split(mcpOnlyRead(t, "census/mcp_right_only_as_ask_dev.sql"), "\n") {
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

func TestMCPRightOnlyAsAskDevClassificationEqualsTheCensus(t *testing.T) {
	raw := mcpOnlyRead(t, "census/mcp_right_only_as_ask_dev.sql")
	read := mcpOnlySpan(t, "the read", raw)
	census := mcpOnlySpan(t, "the census", mcpOnlyRead(t, "census/legacy_ask_dev_grant_census.sql"))
	if read != census {
		t.Fatalf("the read classification differs from the census stmt3 text:\n read %s\ncensus %s", read, census)
	}
	statements := mcpOnlyStatements(t)
	if len(statements) != len(mcpOnlyNames) {
		t.Fatalf("the read holds %d statements, want %v", len(statements), mcpOnlyNames)
	}
	for _, name := range mcpOnlyNames {
		text := statements[name]
		if strings.Count(text, "33554432") != 1 || !strings.Contains(text, "('STOP-COST-GATE "+name+" bytes=' || s.sz::text)::int") {
			t.Errorf("%s holds no single cost gate with the measured size in its STOP text", name)
		}
	}
	if !strings.Contains(statements["stmt1"], census) {
		t.Error("stmt1 does not run the census classification")
	}
	for _, name := range []string{"stmt1", "stmt2"} {
		text := statements[name]
		if !strings.Contains(text, "d.revision = '0171'") || !strings.Contains(text, "('STOP-G "+name+" t_rows=' || c.n)::int") ||
			!strings.Contains(text, "FROM gt") {
			t.Errorf("%s does not read the copy time from the 0171 ledger row with its own stop", name)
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
