//go:build integration

package pgmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
)

// Throwaway exec leg for FORM-14860-2 (prod read: revision, legacy-only set L, ask_dev flag state, legacy-key overrides
// created after the 0171 apply time). It runs the FORM file
// as psql does (one simple-protocol batch, BEGIN READ ONLY ... ROLLBACK) on synthetic rows. Every literal is synthetic.

const (
	form14860Path   = "testdata/form14860/FORM-14860-2.sql"
	form14860SHA256 = "20a1d1775d6395528a68d526a8380de32f306f8bfb644895c00036f31a64145c"
	form14860Cap    = "33554432"
)

type form14860Run struct {
	stmts []map[string]string
	s3    [][2]string
	err   error
}

func (f *grantFixture) runForm14860(t *testing.T, text string) form14860Run {
	t.Helper()
	ctx := context.Background()
	results, err := f.conn.PgConn().Exec(ctx, text).ReadAll()
	var run form14860Run
	for _, result := range results {
		if result.Err != nil && err == nil {
			err = result.Err
		}
		if len(result.FieldDescriptions) == 0 {
			continue
		}
		if result.FieldDescriptions[0].Name == "org8" {
			for _, row := range result.Rows {
				run.s3 = append(run.s3, [2]string{string(row[0]), string(row[1])})
			}
			run.stmts = append(run.stmts, map[string]string{"s3_rows": fmt.Sprint(len(result.Rows))})
			continue
		}
		if len(result.Rows) != 1 {
			t.Fatalf("a FORM statement printed %d rows, want 1", len(result.Rows))
		}
		row := map[string]string{}
		for i, field := range result.FieldDescriptions {
			row[field.Name] = string(result.Rows[0][i])
		}
		run.stmts = append(run.stmts, row)
	}
	run.err = err
	if err != nil {
		if _, rbErr := f.conn.Exec(ctx, "ROLLBACK"); rbErr != nil {
			t.Fatalf("rollback after the FORM error: %v", rbErr)
		}
	}
	return run
}

func form14860Org(t *testing.T, f *grantFixture, id, legacy, ask, license string) {
	t.Helper()
	f.exec(t, "INSERT INTO public.organizations (id, slug, name) VALUES ($1::uuid, $2, $3)", id, "form14860-"+id[len(id)-4:], "Form 14860 "+id[len(id)-4:])
	org := uuid.MustParse(id)
	f.override(t, org, f.flagID(t, legacyKey), legacy)
	f.override(t, org, f.flagID(t, askKey), ask)
	if license != "" {
		f.exec(t, `INSERT INTO public.org_licenses (id, org_id, tier, features_override, managed_by, created_at, updated_at)
VALUES (gen_random_uuid(), $1::uuid, 'team', $2::json, 'stripe', now(), now())`, id, license)
	}
}

// engineL is L through the real engine (licensing.LoadState + Decide): legacy allowed and ask_dev not, per 8-hex cut.
func engineL(t *testing.T, f *grantFixture, orgs []string) (int, map[string]int) {
	t.Helper()
	now := time.Now()
	cuts := map[string]int{}
	total := 0
	for _, org := range orgs {
		decide := func(key string) licensing.Decision {
			state, err := licensing.LoadState(context.Background(), f.conn, org, key, now)
			if err != nil {
				t.Fatal(err)
			}
			return licensing.Decide(key, state)
		}
		if decide(legacyKey).Allowed && !decide(askKey).Allowed {
			total++
			cuts[org[:8]]++
		}
	}
	return total, cuts
}

func TestForm14860ExecLeg(t *testing.T) {
	raw, err := os.ReadFile(form14860Path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if got := hex.EncodeToString(sum[:]); got != form14860SHA256 {
		t.Fatalf("FORM sha256 %s, want %s", got, form14860SHA256)
	}
	form := string(raw)
	if strings.Count(form, form14860Cap) != 5 {
		t.Fatalf("the FORM holds the cap literal %d times, want 5", strings.Count(form, form14860Cap))
	}
	for _, banned := range []string{"\nSET ", "SET LOCAL", "INSERT ", "UPDATE ", "DELETE ", "COMMIT"} {
		if strings.Contains(strings.ToUpper(form), banned) {
			t.Fatalf("the FORM holds %q", banned)
		}
	}

	f := newGrantFixture(t)
	var proof []string
	record := func(format string, args ...any) {
		line := strings.Join(strings.Fields(fmt.Sprintf(format, args...)), " ")
		proof = append(proof, line)
		t.Log("PROOF " + line)
	}
	mutate := func(from, to string, want int) string {
		t.Helper()
		if got := strings.Count(form, from); got != want {
			t.Fatalf("mutant: the FORM holds %q %d times, want %d", from, got, want)
		}
		return strings.ReplaceAll(form, from, to)
	}
	want := func(run form14860Run, stmt int, key, value string) {
		t.Helper()
		if run.err != nil {
			t.Fatalf("FORM error: %v", run.err)
		}
		if len(run.stmts) != 5 {
			t.Fatalf("FORM printed %d statements, want 5", len(run.stmts))
		}
		if got := run.stmts[stmt][key]; got != value {
			t.Fatalf("s%d %s = %q, want %q (row %v)", stmt, key, got, value, run.stmts[stmt])
		}
	}
	// s3 must print TOTAL first, TOTAL = s1 l_total = the engine's L, and the engine's cuts.
	checkL := func(label string, run form14860Run, orgs []string) int {
		t.Helper()
		total, cuts := engineL(t, f, orgs)
		want(run, 1, "l_total", fmt.Sprint(total))
		if len(run.s3) == 0 || run.s3[0] != [2]string{"TOTAL", fmt.Sprint(total)} {
			t.Fatalf("%s: s3 %v, want TOTAL %d first", label, run.s3, total)
		}
		var wantRows, gotRows []string
		for cut, n := range cuts {
			wantRows = append(wantRows, fmt.Sprintf("%s|%d", cut, n))
		}
		for _, row := range run.s3[1:] {
			gotRows = append(gotRows, row[0]+"|"+row[1])
		}
		sort.Strings(wantRows)
		if strings.Join(gotRows, ",") != strings.Join(wantRows, ",") {
			t.Fatalf("%s: s3 cuts %v, the engine says %v", label, gotRows, wantRows)
		}
		for _, key := range []string{"want_org_once", "want_split_sums"} {
			want(run, 1, key, "t")
		}
		record("%s: s1 l_total = s3 TOTAL = engine L = %d, s3 cuts %v", label, total, gotRows)
		return total
	}

	const (
		orgLegacyOverride = "f0f0f0f0-0000-4000-8000-00000000000a"
		orgLegacyLicense  = "f0f0f0f0-0000-4000-8000-00000000000b"
		orgAskOnly        = "f1f1f1f1-0000-4000-8000-00000000000c"
		orgNoGrant        = "f2f2f2f2-0000-4000-8000-00000000000d"
		orgBoth           = "f3f3f3f3-0000-4000-8000-00000000000e"
		orgLatePlant      = "f0f0f0f0-0000-4000-8000-00000000000f"
		orgNUL            = "f4f4f4f4-0000-4000-8000-000000000010"
		orgAfterApply     = "f5f5f5f5-0000-4000-8000-000000000011"
		orgBeforeApply    = "f6f6f6f6-0000-4000-8000-000000000012"
		orgAtApply        = "f7f7f7f7-0000-4000-8000-000000000013"
	)
	orgs := []string{orgLegacyOverride, orgLegacyLicense, orgAskOnly, orgNoGrant, orgBoth}
	form14860Org(t, f, orgLegacyOverride, "on", "", "")
	form14860Org(t, f, orgLegacyLicense, "", "", `{"git_sync": true, "agent_context_runtime": true}`)
	form14860Org(t, f, orgAskOnly, "", "on", "")
	form14860Org(t, f, orgNoGrant, "", "", "")
	form14860Org(t, f, orgBoth, "on", "on", "")

	// Gates: each fires with its cap at 0 and with a wrong table name, before any data row of its statement; the real cap
	// passes (the STOP text reads the sz columns, so the planner cannot fold the cast).
	gates := []struct{ stmt, n, table string }{{"s0", "1", "'alembic_version'"}, {"s1", "4", "'organizations'"}, {"s2", "3", "'org_licenses'"}, {"s3", "3", "'org_licenses'"}, {"s4", "3", "'dho_chain_applied'"}}
	for i, gate := range gates {
		marker := "-- stmt" + gate.stmt[1:]
		start := strings.Index(form, marker)
		end := start + strings.Index(form[start:], "FROM sz)")
		section := form[start:end]
		capFrom := "AND sz.big <= " + form14860Cap
		if !strings.Contains(section, gate.table) || strings.Count(section, capFrom) != 1 || !strings.Contains(section, "'STOP-COST-GATE "+gate.stmt+" n='") {
			t.Fatalf("%s gate section holds no %q, or not one cap", gate.stmt, gate.table)
		}
		run := f.runForm14860(t, form[:start]+strings.Replace(section, capFrom, "AND sz.big <= 0", 1)+form[end:])
		if run.err == nil || !strings.Contains(run.err.Error(), "STOP-COST-GATE "+gate.stmt+" n="+gate.n+" bytes=") || len(run.stmts) != i {
			t.Fatalf("%s cap 0: err %v, %d statements printed, want STOP-COST-GATE %s n=%s and %d statements", gate.stmt, run.err, len(run.stmts), gate.stmt, gate.n, i)
		}
		record("gate %s fires with cap 0 (STOP-COST-GATE %s n=%s) after %d printed statements", gate.stmt, gate.stmt, gate.n, i)
		renamed := form[:start] + strings.Replace(section, gate.table, strings.Replace(gate.table, "'", "'x_", 1), 1) + form[end:]
		run = f.runForm14860(t, renamed)
		wantN := fmt.Sprint(int(gate.n[0]-'0') - 1)
		if run.err == nil || !strings.Contains(run.err.Error(), "STOP-COST-GATE "+gate.stmt+" n="+wantN+" ") || len(run.stmts) != i {
			t.Fatalf("%s wrong table: err %v, want STOP-COST-GATE %s n=%s", gate.stmt, run.err, gate.stmt, wantN)
		}
		record("gate %s fires on a missing table (n=%s)", gate.stmt, wantN)
	}
	run := f.runForm14860(t, mutate("AND sz.priv THEN 0", "AND NOT sz.priv THEN 0", 1))
	if run.err == nil || !strings.Contains(run.err.Error(), "STOP-COST-GATE s4 n=3 bytes=") || !strings.Contains(run.err.Error(), "priv=true") || len(run.stmts) != 4 {
		t.Fatalf("s4 privilege arm: err %v, %d statements printed", run.err, len(run.stmts))
	}
	record("gate s4 privilege arm fires (priv=true inverted) after 4 printed statements")

	// Revision 0170 (before the grant copy): rev_ok f, L > 0, no 0171 ledger row.
	run = f.runForm14860(t, form)
	want(run, 4, "apply_rows", "0")
	want(run, 4, "n", "0")
	record("s4 at 0170: apply_rows 0 (control fails before 0171)")
	want(run, 0, "version_rows", "2")
	want(run, 0, "cutover_rows", "1")
	want(run, 0, "app_head", "170")
	want(run, 0, "rev_ok", "f")
	record("s0 at 0170: version_rows 2 cutover_rows 1 app_head 170 rev_ok f")
	want(run, 1, "orgs_total", "5")
	want(run, 1, "l_override", "1")
	want(run, 1, "l_license", "1")
	want(run, 1, "ask_ok_orgs", "2")
	if checkL("0170 flag on", run, orgs) != 2 {
		t.Fatal("the 0170 matrix must leave L = 2")
	}
	for key, value := range map[string]string{"ask_flag_rows": "1", "ask_flag_on": "1", "ask_flag_tier_ok": "1", "leg_flag_on": "1",
		"ov_ask_on": "2", "ov_leg_on": "2", "lic_rows": "1", "lic_ask_key": "0", "lic_leg_no_ask": "1", "lic_nul": "0"} {
		want(run, 2, key, value)
	}
	record("s2 at 0170: ask flag rows 1 on 1 tier_ok 1, ov_ask_on 2, ov_leg_on 2, lic_leg_no_ask 1")

	// ask_dev flag off: s2 shows it and L takes every legacy holder.
	f.exec(t, "UPDATE public.feature_flags SET is_enabled = false WHERE key = 'ask_dev'")
	run = f.runForm14860(t, form)
	want(run, 2, "ask_flag_on", "0")
	want(run, 1, "ask_ok_orgs", "0")
	if checkL("0170 flag off", run, orgs) != 3 {
		t.Fatal("flag off at 0170 must give L = 3")
	}
	f.exec(t, "UPDATE public.feature_flags SET is_enabled = true WHERE key = 'ask_dev'")
	record("s2 ask_flag_on 0 with the flag off")

	// Apply 0171: rev_ok t at the boundary, L = 0.
	if err := f.upgrade(); err != nil {
		t.Fatalf("the grant copy: %v", err)
	}
	run = f.runForm14860(t, form)
	want(run, 0, "app_head", "171")
	want(run, 0, "rev_ok", "t")
	record("s0 at 0171: app_head 171 rev_ok t")
	for key, value := range map[string]string{"apply_rows": "1", "n": "0", "n_orgs": "0", "n_before": "2", "n_before_updated_after": "0"} {
		want(run, 4, key, value)
	}
	record("s4 at 0171: apply_rows 1, n 0, n_before 2 (legacy rows from before the apply)")
	if checkL("0171 flag on", run, orgs) != 0 || len(run.s3) != 1 {
		t.Fatalf("0171 must give L = 0 and the TOTAL row only: %v", run.s3)
	}
	for key, value := range map[string]string{"ov_ask_on": "3", "lic_ask_key": "1", "lic_leg_no_ask": "0"} {
		want(run, 2, key, value)
	}
	record("0171 L = 0: s3 prints TOTAL|0 only; s2 ov_ask_on 3 lic_leg_no_ask 0")
	clean := run

	f.exec(t, "UPDATE public.feature_flags SET is_enabled = false WHERE key = 'ask_dev'")
	run = f.runForm14860(t, form)
	want(run, 2, "ask_flag_on", "0")
	if checkL("0171 flag off", run, orgs) != 3 {
		t.Fatal("flag off at 0171 must give L = 3")
	}
	f.exec(t, "UPDATE public.feature_flags SET is_enabled = true WHERE key = 'ask_dev'")
	record("0171 flag off moves L 0 -> 3")

	// Rule and control mutants on the clean 0171 state.
	mutants := []struct{ name, from, to, stmtKey string }{
		{"s0 head bound 172", ">= 171, false) AS rev_ok", ">= 172, false) AS rev_ok", "0|rev_ok"},
		{"s0 cutover literal", "FILTER (WHERE version_num = '0066') AS cutover_rows", "FILTER (WHERE version_num = '0067') AS cutover_rows", "0|cutover_rows"},
		{"s1 control orgs_total", "public.organizations o WHERE gate.ok = 0", "public.organizations o WHERE gate.ok = 0 AND false", "1|orgs_total"},
		{"s1 drop NOT ask_ok", "count(*) FILTER (WHERE leg_ok AND NOT ask_ok) AS l_total", "count(*) FILTER (WHERE leg_ok) AS l_total", "1|l_total"},
		{"s2 control ask flag key", "(SELECT count(*) FROM fl WHERE key = 'ask_dev') AS ask_flag_rows", "(SELECT count(*) FROM fl WHERE key = 'ask_devx') AS ask_flag_rows", "2|ask_flag_rows"},
		{"s2 ask flag enabled", "WHERE key = 'ask_dev' AND is_enabled) AS ask_flag_on", "WHERE key = 'ask_dev' AND NOT is_enabled) AS ask_flag_on", "2|ask_flag_on"},
		{"s3 drop NOT ask_ok", "FROM cls WHERE leg_ok AND NOT ask_ok)", "FROM cls WHERE leg_ok)", "3|s3_rows"},
	}
	for _, m := range mutants {
		mutated := f.runForm14860(t, mutate(m.from, m.to, 1))
		if mutated.err != nil || len(mutated.stmts) != 5 {
			t.Fatalf("mutant %q: %v", m.name, mutated.err)
		}
		idx, key := int(m.stmtKey[0]-'0'), m.stmtKey[2:]
		if mutated.stmts[idx][key] == clean.stmts[idx][key] {
			t.Fatalf("mutant %q did not move s%d %s (%s)", m.name, idx, key, clean.stmts[idx][key])
		}
		record("mutant %q moves s%d %s %s -> %s", m.name, idx, key, clean.stmts[idx][key], mutated.stmts[idx][key])
	}

	// A legacy-only grant written after 0171: L = 1 with its cut.
	form14860Org(t, f, orgLatePlant, "on", "", "")
	orgs = append(orgs, orgLatePlant)
	run = f.runForm14860(t, form)
	want(run, 1, "l_override", "1")
	if checkL("0171 late legacy-only plant", run, orgs) != 1 {
		t.Fatal("the late plant must give L = 1")
	}
	want(run, 4, "n", "1")
	want(run, 4, "n_orgs", "1")
	record("s4 after the late plant: n 1 n_orgs 1")

	// Both sides of the 0171 apply time (read from dho_chain_applied, as the FORM does): +1 min counts, -1 min and the
	// exact apply time do not; an ask_dev row after the apply time does not; a before row updated after is INFO.
	plantAt := func(org, key, offset string) {
		t.Helper()
		tag, err := f.conn.Exec(context.Background(), `INSERT INTO public.org_feature_overrides (id, org_id, feature_id, is_enabled, expires_at, config, reason, created_at, updated_at)
SELECT gen_random_uuid(), $1::uuid, fl.id, true, NULL, '{"cell": "form14860"}'::json, 'form 14860 cell', a.applied_at + $3::interval, a.applied_at + $3::interval
FROM public.feature_flags fl, public.dho_chain_applied a WHERE fl.key = $2 AND a.revision = '0171'`, org, key, offset)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("plant %s %s %s: %v %v", org, key, offset, tag, err)
		}
	}
	for _, org := range []string{orgAfterApply, orgBeforeApply, orgAtApply} {
		form14860Org(t, f, org, "", "", "")
		orgs = append(orgs, org)
	}
	plantAt(orgAfterApply, legacyKey, "1 minute")
	plantAt(orgAfterApply, askKey, "1 minute")
	plantAt(orgBeforeApply, legacyKey, "-1 minute")
	plantAt(orgAtApply, legacyKey, "0 seconds")
	f.exec(t, `UPDATE public.org_feature_overrides o SET updated_at = a.applied_at + interval '1 minute' FROM public.dho_chain_applied a, public.feature_flags fl
WHERE a.revision = '0171' AND fl.key = 'agent_context_runtime' AND o.feature_id = fl.id AND o.org_id = $1::uuid`, orgBeforeApply)
	run = f.runForm14860(t, form)
	for key, value := range map[string]string{"apply_rows": "1", "n": "2", "n_orgs": "2", "n_before": "4", "n_before_updated_after": "1"} {
		want(run, 4, key, value)
	}
	record("s4 apply-time boundary: n 2 n_orgs 2 (+1 min and the late plant), n_before 4 (-1 min, exact apply time, 2 pre-0171), n_before_updated_after 1")
	timed := run
	for _, m := range []struct{ name, from, to, key string }{
		{"s4 boundary >=", "WHERE ov.created_at > t.t) AS n,", "WHERE ov.created_at >= t.t) AS n,", "n"},
		{"s4 key ask_dev", "WHERE gate.ok = 0 AND f.key = 'agent_context_runtime') f)", "WHERE gate.ok = 0 AND f.key = 'ask_dev') f)", "n"},
		{"s4 revision 0172", "x.revision = '0171'", "x.revision = '0172'", "apply_rows"},
	} {
		mutated := f.runForm14860(t, mutate(m.from, m.to, 1))
		if mutated.err != nil || len(mutated.stmts) != 5 || mutated.stmts[4][m.key] == timed.stmts[4][m.key] {
			t.Fatalf("mutant %q did not move s4 %s (%v, %v)", m.name, m.key, mutated.err, mutated.stmts)
		}
		record("mutant %q moves s4 %s %s -> %s", m.name, m.key, timed.stmts[4][m.key], mutated.stmts[4][m.key])
	}

	// A NUL escape in a license: counted by s1 and s2, never parsed; dropping the guard makes the FORM fail.
	form14860Org(t, f, orgNUL, "", "", "{\"agent_context_runtime\": \"a"+nulEscape+"b\"}")
	run = f.runForm14860(t, form)
	want(run, 1, "nul_guarded_orgs", "1")
	want(run, 2, "lic_nul", "1")
	record("NUL license: s1 nul_guarded_orgs 1, s2 lic_nul 1")
	guard := "WHEN strpos(l.features_override::text, '" + nulEscape + "') > 0 THEN 'nul'"
	run = f.runForm14860(t, mutate(guard, "WHEN false THEN 'nul'", 3))
	if run.err == nil || !strings.Contains(run.err.Error(), "Unicode escape") {
		t.Fatalf("NUL guard dropped: err %v, want an unsupported Unicode escape error", run.err)
	}
	record("NUL guard dropped: the FORM fails (%s)", "Unicode escape")
	f.exec(t, "DELETE FROM public.org_licenses WHERE org_id = $1::uuid", orgNUL)

	// The ask_dev flag row missing: s2 control 0, L = every legacy holder.
	f.exec(t, "DELETE FROM public.org_feature_overrides WHERE feature_id = (SELECT id FROM public.feature_flags WHERE key = 'ask_dev')")
	f.exec(t, "DELETE FROM public.feature_flags WHERE key = 'ask_dev'")
	run = f.runForm14860(t, form)
	want(run, 2, "ask_flag_rows", "0")
	if checkL("ask_dev flag row missing", run, orgs) != 7 {
		t.Fatal("the missing flag row must give L = 7")
	}
	record("ask_dev flag row missing: s2 ask_flag_rows 0")

	expected := []string{"gate s0 fires with cap 0", "gate s1 fires with cap 0", "gate s2 fires with cap 0", "gate s3 fires with cap 0",
		"gate s0 fires on a missing", "gate s1 fires on a missing", "gate s2 fires on a missing", "gate s3 fires on a missing",
		"s0 at 0170", "0170 flag on:", "s2 at 0170", "0170 flag off:", "s0 at 0171", "0171 flag on:", "0171 L = 0", "0171 flag off moves",
		"mutant \"s0 head bound 172\"", "mutant \"s0 cutover literal\"", "mutant \"s1 control orgs_total\"", "mutant \"s1 drop NOT ask_ok\"",
		"mutant \"s2 control ask flag key\"", "mutant \"s2 ask flag enabled\"", "mutant \"s3 drop NOT ask_ok\"",
		"0171 late legacy-only plant:", "NUL license",
		"gate s4 fires with cap 0", "gate s4 fires on a missing", "gate s4 privilege arm", "s4 at 0170", "s4 at 0171", "s4 after the late plant",
		"s4 apply-time boundary", "mutant \"s4 boundary >=\"", "mutant \"s4 key ask_dev\"", "mutant \"s4 revision 0172\"", "NUL guard dropped", "ask_dev flag row missing: s1", "ask_dev flag row missing: s2"}
	missing := 0
	for _, line := range expected {
		found := false
		for _, got := range proof {
			if strings.Contains(got, line) {
				found = true
			}
		}
		if !found {
			missing++
			t.Errorf("proof line %q is missing", line)
		}
	}
	// Red on purpose: a passing package prints "ok" only, so the proof lines reach the job log through this one line.
	t.Errorf("FORM14860-PROOF-END form_sha256=%s proofs=%d missing=%d (red on purpose; any other error line = a real failure)", form14860SHA256, len(proof), missing)
}
