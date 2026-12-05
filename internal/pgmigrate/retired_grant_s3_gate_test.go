package pgmigrate_test

import (
	"os"
	"strings"
	"testing"
)

// CHAOS-14807: the S3 gate of the retired agent_context_runtime grant counts C1 with the census classification text.

const (
	s3GateCap   = "33554432"
	s3SpanFirst = "flags AS MATERIALIZED ("
	s3SpanLast  = "  FROM tr t)"
)

func s3GateText(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("census/retired_grant_s3_gate.sql")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func s3CensusText(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("census/legacy_ask_dev_grant_census.sql")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// s3ClassificationText is the classification CTE chain of a census-shaped file: from the flags CTE to the end of cls.
func s3ClassificationText(t *testing.T, path, text string) string {
	t.Helper()
	lines := strings.Split(text, "\n")
	first, last := -1, -1
	for i, line := range lines {
		switch line {
		case s3SpanFirst:
			if first >= 0 {
				t.Fatalf("%s holds %q twice", path, s3SpanFirst)
			}
			first = i
		case s3SpanLast:
			if last >= 0 {
				t.Fatalf("%s holds %q twice", path, s3SpanLast)
			}
			last = i
		}
	}
	if first < 0 || last <= first {
		t.Fatalf("%s holds no classification text (%d, %d)", path, first, last)
	}
	return strings.Join(lines[first:last+1], "\n")
}

// s3GateStatements splits the gate file at its "-- stmtN" comments, as the census cell does.
func s3GateStatements(t *testing.T) map[string]string {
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
	for _, line := range strings.Split(s3GateText(t), "\n") {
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

func TestRetiredGrantS3GateClassificationEqualsTheCensus(t *testing.T) {
	raw := s3GateText(t)
	gate, census := s3ClassificationText(t, "the gate file", raw), s3ClassificationText(t, "the census file", s3CensusText(t))
	if gate != census {
		t.Fatalf("the S3 gate classification differs from the census stmt3 text:\n gate %s\ncensus %s", gate, census)
	}
	statements := s3GateStatements(t)
	if len(statements) != 3 {
		t.Fatalf("the gate file holds %d statements, want stmt0, stmt1 and stmt2", len(statements))
	}
	for _, name := range []string{"stmt0", "stmt1", "stmt2"} {
		text := statements[name]
		if !strings.Contains(text, s3GateCap) || !strings.Contains(text, "'STOP-COST-GATE "+name+" bytes=', greatest(") {
			t.Errorf("%s holds no cost gate with a measured STOP text", name)
		}
	}
	if !strings.Contains(statements["stmt2"], census) {
		t.Error("stmt2 does not run the census classification")
	}
	if !strings.Contains(raw, "\nBEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n") || !strings.HasSuffix(raw, "\nROLLBACK;\n") {
		t.Error("the gate file is not one read-only transaction that ends ROLLBACK")
	}
	for _, line := range strings.Split(raw, "\n") {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(line)), "SET ") {
			t.Errorf("the gate file holds a SET statement: %q", line)
		}
	}
}
