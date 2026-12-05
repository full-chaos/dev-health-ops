//go:build integration

package pgmigrate_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// CHAOS-14807: the S3 gate text (census/retired_grant_s3_gate.sql) runs here on synthetic rows, the way the prod read runs it.
// The cell shows the pre-roll shape stopping, each cost gate firing, the pass path after the copy, (b) C1 against the real
// engine over the census matrix, (a) against rows made before, at and after the copy's ledger time, and each planted fault
// moving a count. Every proof line is logged and the final assertion fails if one is missing.

// s3Line reads the one "KIND|key=value|..." line a gate statement returns.
func (f *grantFixture) s3Line(sql string) (map[string]string, error) {
	row, err := f.census(sql)
	if err != nil {
		return nil, err
	}
	line, ok := row["line"].(string)
	if !ok {
		return nil, fmt.Errorf("the statement returned %v, want one line", row)
	}
	parts := strings.Split(line, "|")
	out := map[string]string{"kind": parts[0]}
	for _, part := range parts[1:] {
		key, value, found := strings.Cut(part, "=")
		if !found {
			return nil, fmt.Errorf("line %q: part %q has no value", line, part)
		}
		out[key] = value
	}
	return out, nil
}

func sameLine(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if b[key] != value {
			return false
		}
	}
	return true
}

// s3SetTimes moves the created_at and updated_at of the org's override rows on one flag to the 0171 ledger time plus shift.
func (f *grantFixture) s3SetTimes(t *testing.T, org uuid.UUID, key, column, shift string) {
	t.Helper()
	set := column + " = d.applied_at + $3::interval"
	if column == "both" {
		set = "created_at = d.applied_at + $3::interval, updated_at = d.applied_at + $3::interval"
	}
	tag, err := f.conn.Exec(context.Background(), `UPDATE public.org_feature_overrides o SET `+set+`
FROM public.dho_chain_applied d, public.feature_flags fl
WHERE d.revision = $4 AND fl.id = o.feature_id AND fl.key = $2 AND o.org_id = $1`, org, key, shift, grantCopyRevision)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("move the %s row times of %s: %v (%d rows)", key, org, err, tag.RowsAffected())
	}
}

func TestRetiredGrantS3GateProofs(t *testing.T) {
	f := newGrantFixture(t)
	statements := s3GateStatements(t)
	var proof []string
	record := func(format string, args ...any) {
		line := strings.TrimSpace(strings.Join(strings.Fields(fmt.Sprintf(format, args...)), " "))
		proof = append(proof, line)
		t.Log("PROOF " + line)
	}
	run := func(name string) map[string]string {
		t.Helper()
		got, err := f.s3Line(statements[name])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return got
	}
	want := func(name string, got map[string]string, expected map[string]string) {
		t.Helper()
		for key, value := range expected {
			if got[key] != value {
				t.Errorf("%s %s = %q, want %q (line %v)", name, key, got[key], value, got)
			}
		}
	}

	// The copyable matrix organizations, seeded before the copy.
	copyableLegacy := 0
	for _, spec := range grantMatrix {
		if !refusalSlugs[spec.slug] {
			f.seed(t, spec)
			if spec.legacy != "" {
				copyableLegacy++
			}
		}
	}

	// Before the copy there is no 0171 ledger row: the read stops.
	for _, stop := range []struct{ name, text string }{{"stmt0", "STOP-G stmt0 m0171=0 flags=2"}, {"stmt1", "STOP-G stmt1 t_rows=0 legacy_flags=1"}} {
		if _, err := f.census(statements[stop.name]); err == nil || !strings.Contains(err.Error(), stop.text) {
			t.Fatalf("%s before the copy: error %v, want %s", stop.name, err, stop.text)
		}
	}
	record("pre-roll shape: stmt0 and stmt1 stop with no 0171 ledger row (STOP-G)")

	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	f.requireHead(t)

	// Each cost gate fires with its cap set to 0, and passes with the real cap.
	for _, name := range []string{"stmt0", "stmt1", "stmt2"} {
		text := statements[name]
		if !strings.Contains(text, censusCap) {
			t.Fatalf("%s holds no cost cap literal %s", name, censusCap)
		}
		_, err := f.census(strings.ReplaceAll(text, censusCap, "0"))
		wantText := "STOP-COST-GATE " + name + " bytes="
		if err == nil || !strings.Contains(err.Error(), wantText) {
			t.Fatalf("%s with cap 0: error %v, want %s", name, err, wantText)
		}
		if _, err := f.s3Line(text); err != nil {
			t.Fatalf("%s with the real cap: %v", name, err)
		}
		record("gate %s fires with cap 0 (%s) and passes with the real cap", name, wantText)
	}

	// The pass path: after the copy both counts are 0.
	want("stmt0", run("stmt0"), map[string]string{"kind": "G0", "cost_gate_ok": "0"})
	want("stmt1", run("stmt1"), map[string]string{"kind": "A", "legacy_rows": fmt.Sprint(copyableLegacy), "a_after_t": "0", "a_created_after_t": "0", "a_updated_after_t": "0"})
	want("stmt2", run("stmt2"), map[string]string{"kind": "C1", "c1_total": "0", "c7_expired_ask_row": "0", "nul_guarded_orgs": "0", "dup_license_rows": "0",
		"want_org_once": "true", "want_split_sums": "true"})
	record("pass path after the copy: G0 cost_gate_ok=0, A a_after_t=0 over legacy_rows=%d, C1 c1_total=0 c7=0 nul=0 dup=0", copyableLegacy)

	// (b) C1 against the engine over the census matrix, seeded after the copy and dated before it.
	f.exec(t, "DELETE FROM public.org_feature_overrides")
	f.exec(t, "DELETE FROM public.org_licenses")
	matrix := append([]grantOrg{}, grantMatrix...)
	matrix = append(matrix, grantOrg{slug: "y-nul", license: "{\"agent_context_runtime\": \"a" + nulEscape + "b\"}"})
	orgs := map[string]string{}
	matrixLegacy := 0
	for _, spec := range matrix {
		id := f.seed(t, spec)
		if spec.slug != "y-nul" {
			orgs[spec.slug] = id.String()
		}
		if spec.legacy != "" {
			matrixLegacy++
		}
	}
	f.exec(t, `UPDATE public.org_feature_overrides SET created_at = d.applied_at - interval '1 day', updated_at = d.applied_at - interval '1 day'
FROM public.dho_chain_applied d WHERE d.revision = $1`, grantCopyRevision)
	expected := f.expectedCensus(t, matrix, orgs)
	if expected.c1 == 0 || expected.c2 == 0 || expected.c7 == 0 || expected.c1Override == 0 || expected.c1License == 0 {
		t.Fatalf("the matrix leaves a C1 class empty: %+v", expected)
	}
	clean := run("stmt2")
	want("stmt2", clean, map[string]string{"cand_orgs": fmt.Sprint(expected.cand), "c1_total": fmt.Sprint(expected.c1),
		"c1_override": fmt.Sprint(expected.c1Override), "c1_license": fmt.Sprint(expected.c1License), "c2_explicit_deny": fmt.Sprint(expected.c2),
		"c7_expired_ask_row": fmt.Sprint(expected.c7), "c10_legacy_off_orgs": "0", "nul_guarded_orgs": "1", "dup_license_rows": "0",
		"want_org_once": "true", "want_split_sums": "true"})
	record("stmt2 C1 equals the engine: cand=%d c1=%d (override %d, license %d) c2=%d c7=%d nul=1 dup=0 c10=0",
		expected.cand, expected.c1, expected.c1Override, expected.c1License, expected.c2, expected.c7)
	record("control stmt2 each organization counted once and the path split sums to c1")

	// (a) rows made before, at and after T.
	baseA := run("stmt1")
	want("stmt1", baseA, map[string]string{"legacy_rows": fmt.Sprint(matrixLegacy), "a_after_t": "0"})
	created := f.seed(t, grantOrg{slug: "s3-created-after", legacy: "on"})
	f.s3SetTimes(t, created, legacyKey, "both", "1 minute")
	atT := f.seed(t, grantOrg{slug: "s3-created-at-t", legacy: "on"})
	f.s3SetTimes(t, atT, legacyKey, "both", "0 seconds")
	before := f.seed(t, grantOrg{slug: "s3-just-before", legacy: "off"})
	f.s3SetTimes(t, before, legacyKey, "both", "-1 millisecond")
	updated, err := uuid.Parse(orgs["a-override"])
	if err != nil {
		t.Fatal(err)
	}
	f.s3SetTimes(t, updated, legacyKey, "updated_at", "1 minute")
	askAfter := f.seed(t, grantOrg{slug: "s3-ask-after", ask: "on"})
	f.s3SetTimes(t, askAfter, askKey, "both", "1 minute")
	cleanA := run("stmt1")
	want("stmt1", cleanA, map[string]string{"legacy_rows": fmt.Sprint(matrixLegacy + 3), "a_after_t": "3", "a_created_after_t": "2", "a_updated_after_t": "1"})
	record("stmt1 a_after_t=3 (created 2, updated 1) over legacy_rows=%d: rows dated before T, at T - 1 ms and an ask_dev row after T are not counted", matrixLegacy+3)

	// Each planted fault moves a count. The C1 base is read again here: the (a) rows above moved it.
	clean = run("stmt2")
	plants := []struct {
		name, statement, from, to, wantErr string
	}{
		{"drop the after-T test", "stmt1", "WHERE o.created_at >= t.applied_at OR o.updated_at >= t.applied_at", "WHERE true", ""},
		{"read only the created time", "stmt1", " OR o.updated_at >= t.applied_at", "", ""},
		{"count only rows made strictly after T", "stmt1", ">= t.applied_at", "> t.applied_at", ""},
		{"count the rows of every flag", "stmt1", "o.feature_id = (SELECT f.id FROM f)", "true", ""},
		{"drop the ask_dev expiry test", "stmt2", "(p.a_exp IS NULL OR p.a_exp > now())", "true", ""},
		{"drop the legacy expiry test", "stmt2", "(p.l_exp IS NULL OR p.l_exp > now())", "true", ""},
		{"drop the zero rule", "stmt2", "WHEN s.sig = '' THEN false", "WHEN s.sig = '' THEN true", ""},
		{"read an empty array as truthy", "stmt2", "(json_typeof(p.v_leg) = 'array' AND p.v_leg::text ~ '^\\[\\s*\\]$')", "false", ""},
		{"drop the NUL guard", "stmt2", "strpos(l.features_override::text, '" + "\\" + "u0000') > 0", "false", "unsupported Unicode escape sequence"},
		{"count an organization once per source", "stmt2", "UNION SELECT org_id FROM lic", "UNION ALL SELECT org_id FROM lic", ""},
	}
	for _, plant := range plants {
		text := statements[plant.statement]
		if !strings.Contains(text, plant.from) {
			t.Fatalf("plant %q: the %s text does not hold %q", plant.name, plant.statement, plant.from)
		}
		mutated, err := f.s3Line(strings.ReplaceAll(text, plant.from, plant.to))
		if err != nil && plant.wantErr != "" && strings.Contains(err.Error(), plant.wantErr) {
			record("plant %q makes the %s statement fail (%s): the guard keeps it from running", plant.name, plant.statement, plant.wantErr)
			continue
		}
		if err != nil {
			t.Fatalf("plant %q: %v", plant.name, err)
		}
		base := clean
		if plant.statement == "stmt1" {
			base = cleanA
		}
		if sameLine(base, mutated) {
			t.Errorf("plant %q did not move any count: %v", plant.name, mutated)
		}
		record("plant %q moves the %s line", plant.name, plant.statement)
	}

	expectedProof := []string{"pre-roll shape", "gate stmt0", "gate stmt1", "gate stmt2", "pass path after the copy", "stmt2 C1 equals the engine",
		"control stmt2", "stmt1 a_after_t=3"}
	for _, plant := range plants {
		expectedProof = append(expectedProof, fmt.Sprintf("plant %q", plant.name))
	}
	for _, expected := range expectedProof {
		found := false
		for _, line := range proof {
			if strings.Contains(line, expected) {
				found = true
			}
		}
		if !found {
			t.Errorf("proof line %q is missing", expected)
		}
	}
}
