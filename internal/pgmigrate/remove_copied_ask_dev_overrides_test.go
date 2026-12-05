package pgmigrate_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// CHAOS-14922: the removal of the 2 ask_dev override rows that revision 0171 copied (census/remove_copied_ask_dev_overrides.sql)
// is PRE (read-only) -> WRITE (one transaction, exactly the 2 rows by key) -> POST (read-only). The repo file holds a synthetic
// target; the prod run card's 0600 copy replaces only that text. TestRemoveCopiedAskDevOverridesProofs (integration) runs it.

const removalSyntheticTarget = "target(org8, stamp) AS MATERIALIZED (VALUES ('0000000a', '2000-01-01T00:00:00Z'), ('0000000b', '2000-01-02T00:00:00Z')),"

var removalNames = []string{"stmt0", "stmt1", "stmt2", "stmt3", "stmt4"}

func removalText(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("census/remove_copied_ask_dev_overrides.sql")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// removalStatements splits the file at its "-- stmtN" comments; a statement ends at a transaction line. The DO block's own
// BEGIN and END lines are not transaction lines.
func removalStatements(t *testing.T) map[string]string {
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
	for _, line := range strings.Split(removalText(t), "\n") {
		switch {
		case strings.HasPrefix(line, "-- stmt"):
			flush()
			name = strings.Fields(strings.TrimPrefix(line, "-- "))[0]
		case line == "BEGIN;" || line == "COMMIT;" || line == "ROLLBACK;" || line == "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;":
			flush()
		case strings.HasPrefix(line, "--"):
		case name != "":
			body = append(body, line)
		}
	}
	flush()
	return out
}

func TestRemoveCopiedAskDevOverridesShape(t *testing.T) {
	raw := removalText(t)
	statements := removalStatements(t)
	if len(statements) != len(removalNames) {
		t.Fatalf("the file holds %d statements, want %v", len(statements), removalNames)
	}
	var tx []string
	for _, line := range strings.Split(raw, "\n") {
		switch line {
		case "BEGIN;", "COMMIT;", "ROLLBACK;", "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;":
			tx = append(tx, line)
		}
	}
	wantTx := []string{"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;", "ROLLBACK;", "BEGIN;", "COMMIT;", "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;", "ROLLBACK;"}
	if strings.Join(tx, " ") != strings.Join(wantTx, " ") {
		t.Fatalf("transactions %v, want PRE read-only, one write, POST read-only %v", tx, wantTx)
	}
	for _, name := range []string{"stmt0", "stmt1", "stmt3", "stmt4"} {
		if !strings.Contains(statements[name], "('STOP-COST-GATE "+name+" bytes=' || s.sz::text)::int") {
			t.Errorf("%s holds no cost gate with the measured size in its STOP text", name)
		}
	}
	write := statements["stmt2"]
	for _, want := range []string{
		"RAISE EXCEPTION 'STOP-COST-GATE stmt2 bytes=%', sz;",
		"IF coalesce(array_length(ids, 1), 0) <> 2 THEN",
		"WITH d AS (DELETE FROM public.org_feature_overrides o WHERE o.id = ANY(ids) RETURNING o.id)",
		"IF gone IS DISTINCT FROM ids THEN",
	} {
		if !strings.Contains(write, want) {
			t.Errorf("the write does not hold %q", want)
		}
	}
	if strings.Count(raw, "DELETE FROM") != 1 || strings.Contains(raw, "UPDATE ") || strings.Contains(raw, "INSERT ") {
		t.Error("the file writes anything but the one DELETE by the captured keys")
	}
	if strings.Count(raw, removalSyntheticTarget) != 4 {
		t.Errorf("the synthetic target is in %d places, want 4 (stmt1, stmt2, stmt3, stmt4)", strings.Count(raw, removalSyntheticTarget))
	}
	for _, name := range []string{"stmt1", "stmt2", "stmt3", "stmt4"} {
		if !strings.Contains(statements[name], removalSyntheticTarget) {
			t.Errorf("%s does not hold the target text", name)
		}
	}
	if got := regexp.MustCompile(`'[0-9a-f]{8}'`).FindAllString(raw, -1); strings.Join(got, ",") != strings.Repeat("'0000000a','0000000b',", 4)[:len(strings.Repeat("'0000000a','0000000b',", 4))-1] {
		t.Errorf("the file holds an org prefix that is not the synthetic target: %v", got)
	}
	if strings.Contains(raw, "::jsonb") {
		t.Error("the file casts to jsonb")
	}
	for _, line := range strings.Split(raw, "\n") {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(line)), "SET ") {
			t.Errorf("the file holds a SET statement: %q", line)
		}
	}
}
