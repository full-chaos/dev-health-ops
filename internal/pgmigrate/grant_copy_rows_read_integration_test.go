//go:build integration

package pgmigrate_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CHAOS-14922: the read of the ask_dev grants that revision 0171 copied (census/grant_copy_rows_read.sql) runs here on synthetic
// rows, the way the prod read runs it. The real 0171 runs over a copied override row, a deny mirror, a copied license JSON key,
// an object and an array bundle, and rows it must not count: a license and a bundle that held both keys before the copy, and
// rows written after it. The cell shows the pre-copy shape stopping, each cost gate firing, every statement printing exactly
// the copies, and each planted fault moving a line or failing the statement. Every proof line is logged; a missing one fails.

// formLines runs one statement in a read-only repeatable-read transaction that is rolled back and returns its line column.
func (f *grantFixture) formLines(sql string) ([]string, error) {
	ctx := context.Background()
	tx, err := f.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// utcSecond reads one time column as the read prints it.
func (f *grantFixture) utcSecond(t *testing.T, query string, args ...any) string {
	t.Helper()
	var out string
	if err := f.conn.QueryRow(context.Background(), "SELECT to_char(("+query+") AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')", args...).Scan(&out); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return out
}

func sortedLines(lines []string) []string {
	out := slices.Clone(lines)
	slices.Sort(out)
	return out
}

func TestGrantCopyRowsReadProofs(t *testing.T) {
	f := newGrantFixture(t)
	statements := copiedRowsStatements(t)
	var proof []string
	record := func(format string, args ...any) {
		line := fmt.Sprintf(format, args...)
		proof = append(proof, line)
		t.Log("PROOF " + line)
	}
	run := func(name string) []string {
		t.Helper()
		got, err := f.formLines(statements[name])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return got
	}

	// Before the copy: what 0171 copies, and a license and a bundle that already hold both keys.
	copyOn := f.seed(t, grantOrg{slug: "cr-copy-on", legacy: "on"})
	denyMirror := f.seed(t, grantOrg{slug: "cr-deny-mirror", legacy: "off"})
	copyTouched := f.seed(t, grantOrg{slug: "cr-copy-touched", legacy: "on"})
	jsonCopy := f.seed(t, grantOrg{slug: "cr-json-copy", licLegacy: "true"})
	f.seed(t, grantOrg{slug: "cr-json-both-before", licLegacy: "true", licAsk: "true"})
	jsonTouched := f.seed(t, grantOrg{slug: "cr-json-touched", licLegacy: "true"})
	f.bundle(t, "cr-object", `{"agent_context_runtime": true}`)
	f.bundle(t, "cr-array", `["agent_context_runtime"]`)
	f.bundle(t, "cr-both-before", `{"agent_context_runtime": true, "ask_dev": true}`)

	// With no 0171 ledger row every statement that needs the copy time stops.
	for _, stop := range []struct{ name, text string }{
		{"stmt0", "STOP-G stmt0 m0171=0 flags=2"}, {"stmt3", "STOP-G stmt3 t_rows=0"},
		{"stmt4", "STOP-G stmt4 t_rows=0"}, {"stmt5", "STOP-G stmt5 t_rows=0"},
	} {
		if _, err := f.formLines(statements[stop.name]); err == nil || !strings.Contains(err.Error(), stop.text) {
			t.Fatalf("%s before the copy: error %v, want %s", stop.name, err, stop.text)
		}
	}
	record("pre-copy shape: stmt0, stmt3, stmt4 and stmt5 stop with no 0171 ledger row (STOP-G)")

	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	f.requireHead(t)

	// After the copy: an admin ask_dev grant, later writes to a copied override row and a copied license, and NUL escapes.
	f.seed(t, grantOrg{slug: "cr-admin-later", ask: "on"})
	f.exec(t, `UPDATE public.org_feature_overrides o SET updated_at = d.applied_at + interval '1 minute'
FROM public.dho_chain_applied d, public.feature_flags fl
WHERE d.revision = $1 AND fl.id = o.feature_id AND fl.key = $2 AND o.org_id = $3`, grantCopyRevision, askKey, copyTouched)
	f.exec(t, `UPDATE public.org_licenses l SET updated_at = d.applied_at + interval '1 minute'
FROM public.dho_chain_applied d WHERE d.revision = $1 AND l.org_id = $2`, grantCopyRevision, jsonTouched)
	f.seed(t, grantOrg{slug: "cr-nul-license", license: `{"agent_context_runtime": "a` + nulEscape + `b", "ask_dev": "a` + nulEscape + `b"}`})
	f.bundle(t, "cr-nul-bundle", `["agent_context_runtime", "ask_dev", "a`+nulEscape+`b"]`)

	// Each cost gate fires with its cap set to 0 and passes with the real cap.
	for _, name := range copiedRowsNames {
		text := statements[name]
		if strings.Count(text, censusCap) != 1 {
			t.Fatalf("%s holds the cost cap literal %s %d times, want once", name, censusCap, strings.Count(text, censusCap))
		}
		wantText := "STOP-COST-GATE " + name + " bytes="
		if _, err := f.formLines(strings.ReplaceAll(text, censusCap, "0")); err == nil || !strings.Contains(err.Error(), wantText) {
			t.Fatalf("%s with cap 0: error %v, want %s", name, err, wantText)
		}
		run(name)
		record("gate %s fires with cap 0 (%s) and passes with the real cap", name, wantText)
	}

	// Every statement prints exactly the copies.
	copyTime := f.utcSecond(t, "SELECT applied_at FROM public.dho_chain_applied WHERE revision = $1", grantCopyRevision)
	legacyTime := func(org uuid.UUID, column string) string {
		return f.utcSecond(t, "SELECT o."+column+" FROM public.org_feature_overrides o JOIN public.feature_flags fl ON fl.id = o.feature_id WHERE fl.key = $1 AND o.org_id = $2", legacyKey, org)
	}
	bundle8 := func(key string) string {
		var id uuid.UUID
		if err := f.conn.QueryRow(context.Background(), "SELECT id FROM public.feature_bundles WHERE key = $1", key).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id.String()[:8]
	}
	bundleCreated := func(key string) string {
		return f.utcSecond(t, "SELECT created_at FROM public.feature_bundles WHERE key = $1", key)
	}
	want := map[string][]string{
		"stmt0": {"G0|cost_gate_ok=0"},
		"stmt1": {"F|flag_rows=2|rows_two=true"},
		"stmt2": {
			"OV|org8=" + copyOn.String()[:8] + "|kind=copy_allow|ask_is_enabled=true|legacy_is_enabled=true|expires_at=-|created_at=" +
				legacyTime(copyOn, "created_at") + "|updated_at=" + legacyTime(copyOn, "updated_at"),
			"OV|org8=" + denyMirror.String()[:8] + "|kind=copy_deny_or_mirror|ask_is_enabled=false|legacy_is_enabled=false|expires_at=-|created_at=" +
				legacyTime(denyMirror, "created_at") + "|updated_at=" + legacyTime(denyMirror, "updated_at"),
		},
		"stmt3": {"LIC|org8=" + jsonCopy.String()[:8] + "|stripe_managed=true|ask_json_type=boolean|is_enabled=true|expires_at=-|created_at=" +
			f.utcSecond(t, "SELECT created_at FROM public.org_licenses WHERE org_id = $1", jsonCopy) + "|updated_at=" + copyTime},
		"stmt4": {
			"BUN|bundle8=" + bundle8("cr-object") + "|kind=object|plan_links=0|created_at=" + bundleCreated("cr-object") + "|updated_at=" + copyTime,
			"BUN|bundle8=" + bundle8("cr-array") + "|kind=array|plan_links=0|created_at=" + bundleCreated("cr-array") + "|updated_at=" + copyTime,
		},
		"stmt5": {"K|override_copy_rows=2|override_copy_orgs=2|ask_override_rows_total=4|license_copy_rows=1|license_legacy_without_ask=0" +
			"|license_both_keys_not_t=2|bundle_copy_rows=2|bundle_both_keys_not_t=1|copied_orgs=3|nul_licenses=1|nul_bundles=1"},
	}
	clean := map[string][]string{}
	for _, name := range copiedRowsNames {
		clean[name] = run(name)
		if got, expected := sortedLines(clean[name]), sortedLines(want[name]); !slices.Equal(got, expected) {
			t.Errorf("%s printed\n %s\nwant\n %s", name, strings.Join(got, "\n "), strings.Join(expected, "\n "))
		}
	}
	record("pass path: stmt2 lists the copy and the deny mirror only, not the row touched later nor the admin grant")
	record("pass path: stmt3 lists the copied license only, not the both-keys license from before the copy nor the license touched later")
	record("pass path: stmt4 lists the object and the array bundle only, not the both-keys bundle from before the copy")
	record("pass path: stmt5 %s", clean["stmt5"][0])

	// Each planted fault moves a line or fails the statement.
	plants := []struct {
		name, statement, from, to, wantErr string
	}{
		{"drop the license copy time test", "stmt5", " AND lic.updated_at = t.applied_at", "", ""},
		{"drop the bundle copy time test", "stmt5", " AND b.updated_at = t.applied_at", "", ""},
		{"drop the updated_at match of the override copy", "stmt5", " AND a.updated_at = l.updated_at", "", ""},
		{"list a copied row that a later write changed", "stmt2", " AND a.updated_at = l.updated_at", "", ""},
		{"list every both-keys license", "stmt3", " AND lic.updated_at = t.applied_at", "", ""},
		{"list every both-keys bundle", "stmt4", " AND b.updated_at = t.applied_at", "", ""},
		{"drop the license NUL guard", "stmt5", "strpos(l.features_override::text, '" + nulEscape + "') > 0", "false", "unsupported Unicode escape sequence"},
	}
	for _, plant := range plants {
		text := statements[plant.statement]
		if !strings.Contains(text, plant.from) {
			t.Fatalf("plant %q: the %s text does not hold %q", plant.name, plant.statement, plant.from)
		}
		mutated, err := f.formLines(strings.ReplaceAll(text, plant.from, plant.to))
		if err != nil && plant.wantErr != "" && strings.Contains(err.Error(), plant.wantErr) {
			record("plant %q makes the %s statement fail (%s): the guard keeps it from running", plant.name, plant.statement, plant.wantErr)
			continue
		}
		if err != nil {
			t.Fatalf("plant %q: %v", plant.name, err)
		}
		if slices.Equal(sortedLines(mutated), sortedLines(clean[plant.statement])) {
			t.Errorf("plant %q did not move the %s output: %v", plant.name, plant.statement, mutated)
			continue
		}
		record("plant %q moves the %s output", plant.name, plant.statement)
	}

	expectedProof := []string{"pre-copy shape"}
	for _, name := range copiedRowsNames {
		expectedProof = append(expectedProof, "gate "+name+" fires")
	}
	expectedProof = append(expectedProof, "pass path: stmt2", "pass path: stmt3", "pass path: stmt4", "pass path: stmt5")
	for _, plant := range plants {
		expectedProof = append(expectedProof, fmt.Sprintf("plant %q", plant.name))
	}
	for _, expected := range expectedProof {
		if !slices.ContainsFunc(proof, func(line string) bool { return strings.Contains(line, expected) }) {
			t.Errorf("proof line %q is missing", expected)
		}
	}
}
