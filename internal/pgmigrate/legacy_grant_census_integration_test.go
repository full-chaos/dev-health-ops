//go:build integration

package pgmigrate_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
)

// CHAOS-14804: the S0 census text (census/legacy_ask_dev_grant_census.sql) runs here on synthetic rows. The cell shows each
// cost gate firing, the counts against the real engine (licensing.LoadState and Decide), the control WANTs and each
// planted fault moving a count. Every proof line is logged and the final assertion fails if one is missing.

const censusCap = "33554432"

func censusStatements(t *testing.T) map[string]string {
	t.Helper()
	raw, err := os.ReadFile("census/legacy_ask_dev_grant_census.sql")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	name := ""
	var body []string
	flush := func() {
		if name != "" {
			out[name] = strings.TrimSpace(strings.Join(body, "\n"))
		}
		name, body = "", nil
	}
	for _, line := range strings.Split(string(raw), "\n") {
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
	for _, want := range []string{"stmt0", "stmt1", "stmt2", "stmt3", "stmt4"} {
		if out[want] == "" {
			t.Fatalf("the census file has no %s", want)
		}
	}
	return out
}

// census runs one statement the way the prod read does: a read-only repeatable-read transaction that is rolled back.
func (f *grantFixture) census(sql string) (map[string]any, error) {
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
	defer rows.Close()
	names := rows.FieldDescriptions()
	var got map[string]any
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		got = map[string]any{}
		for i, value := range values {
			got[names[i].Name] = value
		}
	}
	return got, rows.Err()
}

func asInt(t *testing.T, row map[string]any, key string) int64 {
	t.Helper()
	value, ok := row[key].(int64)
	if !ok {
		t.Fatalf("census column %s is %v (%T), want a count", key, row[key], row[key])
	}
	return value
}

func asBool(t *testing.T, row map[string]any, key string) bool {
	t.Helper()
	value, ok := row[key].(bool)
	if !ok {
		t.Fatalf("census column %s is %v (%T), want a boolean", key, row[key], row[key])
	}
	return value
}

func sameRow(a, b map[string]any) bool {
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

type censusWant struct {
	cand, c1, c1Override, c1License, c1Stripe, c1Other, c2, c7, c5, c8, c9, c6On, c6Off, c6Expired int64
}

// expectedCensus is the matrix counted through the real engine, apart from the organization with the NUL escape.
func (f *grantFixture) expectedCensus(t *testing.T, matrix []grantOrg, orgs map[string]string) censusWant {
	t.Helper()
	var want censusWant
	now := time.Now()
	for _, spec := range matrix {
		org := orgs[spec.slug]
		if org == "" {
			continue
		}
		decide := func(key string) licensing.Decision {
			state, err := licensing.LoadState(context.Background(), f.conn, org, key, now)
			if err != nil {
				t.Fatal(err)
			}
			return licensing.Decide(key, state)
		}
		legacy, ask := decide(legacyKey), decide(askKey)
		if spec.legacy != "" || spec.ask != "" || spec.licLegacy != "" || spec.licAsk != "" {
			want.cand++
		}
		denied := ask.Reason == licensing.ReasonOrgOverrideDisabled || ask.Reason == licensing.ReasonLicenseOverrideDisabled
		switch {
		case legacy.Allowed && !ask.Allowed:
			want.c1++
			if spec.legacy == "on" {
				want.c1Override++
			} else {
				want.c1License++
			}
			if spec.licLegacy != "" || spec.licAsk != "" || spec.managedBy != "" {
				if spec.managedBy == "" || spec.managedBy == "stripe" {
					want.c1Stripe++
				} else {
					want.c1Other++
				}
			} else {
				want.c1Other++
			}
			if denied {
				want.c2++
			} else if spec.legacy == "on" && strings.HasPrefix(spec.ask, "expired") {
				want.c7++
			}
		case ask.Allowed && !legacy.Allowed:
			want.c5++
		}
		if spec.legacy == "off" && spec.ask == "" && !ask.Allowed {
			want.c8++
		}
		if spec.legacy == "off" && strings.HasPrefix(spec.ask, "expired") && !ask.Allowed {
			want.c9++
		}
		switch {
		case spec.legacy == "on":
			want.c6On++
		case spec.legacy == "off":
			want.c6Off++
		case strings.HasPrefix(spec.legacy, "expired"):
			want.c6Expired++
		}
	}
	return want
}

func TestLegacyGrantCensusProofs(t *testing.T) {
	f := newGrantFixture(t)
	statements := censusStatements(t)
	var proof []string
	record := func(format string, args ...any) {
		line := strings.TrimSpace(strings.Join(strings.Fields(fmt.Sprintf(format, args...)), " "))
		proof = append(proof, line)
		t.Log("PROOF " + line)
	}

	matrix := append([]grantOrg{}, grantMatrix...)
	matrix = append(matrix, grantOrg{slug: "y-nul", license: "{\"agent_context_runtime\": \"a" + nulEscape + "b\"}"})
	orgs := map[string]string{}
	for _, spec := range matrix {
		id := f.seed(t, spec)
		if spec.slug != "y-nul" {
			orgs[spec.slug] = id.String()
		}
	}
	f.bundle(t, "census-list", `["git_sync", "agent_context_runtime"]`)
	f.bundle(t, "census-object", `{"agent_context_runtime": true}`)
	f.bundle(t, "census-both", `["agent_context_runtime", "ask_dev"]`)
	f.bundle(t, "census-none", `["git_sync"]`)
	f.bundle(t, "census-scalar", `"x"`)
	f.bundle(t, "census-empty", `[]`)
	f.bundle(t, "census-nul", "[\"agent_context_runtime\", \"a"+nulEscape+"b\"]")

	// Each cost gate fires with its cap set to 0, and passes with the real cap.
	for _, name := range []string{"stmt0", "stmt1", "stmt2", "stmt3", "stmt4"} {
		text := statements[name]
		if !strings.Contains(text, censusCap) {
			t.Fatalf("%s holds no cost cap literal %s", name, censusCap)
		}
		_, err := f.census(strings.ReplaceAll(text, censusCap, "0"))
		wantText := "STOP-COST-GATE " + name
		if name == "stmt0" {
			wantText = "STOP-G0"
		}
		if err == nil || !strings.Contains(err.Error(), wantText) {
			t.Fatalf("%s with cap 0: error %v, want %s", name, err, wantText)
		}
		if _, err := f.census(text); err != nil {
			t.Fatalf("%s with the real cap: %v", name, err)
		}
		record("gate %s fires with cap 0 (%s) and passes with the real cap", name, wantText)
	}

	// Controls.
	if row, err := f.census(statements["stmt1"]); err != nil || asInt(t, row, "orgs_total") != int64(len(matrix)) {
		t.Fatalf("stmt1 control: %v %v", row, err)
	}
	record("control stmt1 orgs_total = %d", len(matrix))
	flags, err := f.census(statements["stmt2"])
	if err != nil || !asBool(t, flags, "rows_two") || asInt(t, flags, "ask_dev_usable") != 1 || asInt(t, flags, "legacy_usable") != 1 {
		t.Fatalf("stmt2 control: %v %v", flags, err)
	}
	record("control stmt2 both flag rows present and enabled")

	// The census against the engine.
	clean, err := f.census(statements["stmt3"])
	if err != nil {
		t.Fatalf("stmt3: %v", err)
	}
	want := f.expectedCensus(t, matrix, orgs)
	for key, expected := range map[string]int64{
		"cand_orgs": want.cand, "c1_total": want.c1, "c1_override": want.c1Override, "c1_license": want.c1License,
		"c1_stripe": want.c1Stripe, "c1_other": want.c1Other, "c2_explicit_deny": want.c2, "c7_expired_ask_row": want.c7,
		"c5_ask_only": want.c5, "c8_deny_mirror": want.c8, "c9_deny_expired_ask_row": want.c9, "c6_active_enabled": want.c6On, "c6_active_disabled": want.c6Off, "c6_expired": want.c6Expired,
	} {
		if got := asInt(t, clean, key); got != expected {
			t.Errorf("stmt3 %s = %d, the engine says %d", key, got, expected)
		}
	}
	if asInt(t, clean, "nul_guarded_orgs") != 1 || asInt(t, clean, "dup_license_rows") != 0 || asInt(t, clean, "c10_legacy_off_orgs") != 0 {
		t.Errorf("stmt3 guards: nul %v dup %v c10 %v", clean["nul_guarded_orgs"], clean["dup_license_rows"], clean["c10_legacy_off_orgs"])
	}
	if !asBool(t, clean, "want_org_once") || !asBool(t, clean, "want_split_sums") {
		t.Errorf("stmt3 control WANTs: %v", clean)
	}
	if want.c1 == 0 || want.c2 == 0 || want.c7 == 0 || want.c5 == 0 || want.c8 == 0 || want.c9 == 0 {
		t.Fatalf("the matrix leaves a class empty: %+v", want)
	}
	record("stmt3 counts equal the engine: c1=%d (override %d, license %d, stripe %d, other %d) c2=%d c7=%d c5=%d c8=%d c9=%d c6=%d/%d/%d nul=1 dup=0 c10=0",
		want.c1, want.c1Override, want.c1License, want.c1Stripe, want.c1Other, want.c2, want.c7, want.c5, want.c8, want.c9, want.c6On, want.c6Off, want.c6Expired)
	record("control stmt3 each organization counted once and the path split sums to c1")

	bundles, err := f.census(statements["stmt4"])
	if err != nil || asInt(t, bundles, "bundles_total") != 7 || asInt(t, bundles, "c4_bundles") != 2 || asInt(t, bundles, "nul_bundles") != 1 ||
		asInt(t, bundles, "c10_legacy_off_bundles") != 0 || !asBool(t, bundles, "want_partition") {
		t.Fatalf("stmt4: %v %v", bundles, err)
	}
	record("stmt4 bundles_total=7 c4_bundles=2 nul_bundles=1 c10_legacy_off_bundles=0 and the partition holds")

	// Each planted fault moves a count.
	plants := []struct {
		name, statement, from, to, wantErr string
	}{
		{"drop the ask_dev expiry test", "stmt3", "(p.a_exp IS NULL OR p.a_exp > now())", "true", ""},
		{"drop the zero rule", "stmt3", "WHEN s.sig = '' THEN false", "WHEN s.sig = '' THEN true", ""},
		{"read a number that rounds to zero as truthy", "stmt3", "WHEN s.e10 <> -324 THEN s.e10 > -324", "WHEN s.e10 <> -324 THEN true", ""},
		{"drop the NUL guard", "stmt3", "strpos(l.features_override::text, '" + "\\" + "u0000') > 0", "false", "unsupported Unicode escape sequence"},
		{"count an organization once per source", "stmt3", "UNION SELECT org_id FROM lic", "UNION ALL SELECT org_id FROM lic", ""},
		{"drop the no-ask-row condition of the deny mirror", "stmt3", "AND NOT a_has AND NOT ask_ok AND a_present) AS c8_deny_mirror", " AND a_present) AS c8_deny_mirror", ""},
		{"drop the legacy-flag test of the key-holder count", "stmt3", "WHERE NOT l_usable AND (l_has OR v_leg IS NOT NULL)) AS c10_legacy_off_orgs", "WHERE (l_has OR v_leg IS NOT NULL)) AS c10_legacy_off_orgs", ""},
		{"drop the bundle NUL guard", "stmt4", "strpos(b.features::text, '" + "\\" + "u0000') > 0", "false", "unsupported Unicode escape sequence"},
		{"drop the legacy-flag test of the bundle count", "stmt4", "WHERE has_leg AND NOT (SELECT l_usable FROM lf)) AS c10_legacy_off_bundles", "WHERE has_leg) AS c10_legacy_off_bundles", ""},
		{"drop the expired-row condition of the deny arm", "stmt3", "AND a_has AND NOT a_active AND NOT ask_ok) AS c9_deny_expired_ask_row", "AND NOT ask_ok) AS c9_deny_expired_ask_row", ""},
		{"miss the array form of a bundle", "stmt4", "e::text = '\"agent_context_runtime\"'", "e::text = '\"agent_context_runtime_x\"'", ""},
	}
	for _, plant := range plants {
		text := statements[plant.statement]
		if !strings.Contains(text, plant.from) {
			t.Fatalf("plant %q: the %s text does not hold %q", plant.name, plant.statement, plant.from)
		}
		mutated, err := f.census(strings.Replace(text, plant.from, plant.to, -1))
		if err != nil && plant.wantErr != "" && strings.Contains(err.Error(), plant.wantErr) {
			record("plant %q makes the %s statement fail (%s): the guard keeps it from running", plant.name, plant.statement, plant.wantErr)
			continue
		}
		if err != nil {
			t.Fatalf("plant %q: %v", plant.name, err)
		}
		base := clean
		if plant.statement == "stmt4" {
			base = bundles
		}
		if sameRow(base, mutated) {
			t.Errorf("plant %q did not move any count: %v", plant.name, mutated)
		}
		record("plant %q moves the %s row", plant.name, plant.statement)
	}

	// The legacy flag disabled: every holder of the legacy key is counted (the copy refuses on it), and the same text with
	// the flag enabled counted none above.
	holders := int64(0)
	for _, spec := range matrix {
		if spec.legacy != "" || spec.licLegacy != "" {
			holders++
		}
	}
	f.exec(t, "UPDATE public.feature_flags SET is_enabled = false WHERE key = 'agent_context_runtime'")
	off, err := f.census(statements["stmt3"])
	if err != nil || asInt(t, off, "c10_legacy_off_orgs") != holders {
		t.Fatalf("stmt3 with the legacy flag disabled: c10 %v (want %d) %v", off["c10_legacy_off_orgs"], holders, err)
	}
	offBundles, err := f.census(statements["stmt4"])
	if err != nil || asInt(t, offBundles, "c10_legacy_off_bundles") != 3 {
		t.Fatalf("stmt4 with the legacy flag disabled: c10 %v (want 3) %v", offBundles["c10_legacy_off_bundles"], err)
	}
	f.exec(t, "UPDATE public.feature_flags SET is_enabled = true WHERE key = 'agent_context_runtime'")
	record("stmt3 c10_legacy_off_orgs=%d and stmt4 c10_legacy_off_bundles=3 with the legacy flag disabled (0 and 0 with it enabled)", holders)

	// The ask_dev flag row missing: 0171 writes no deny mirror, so the census counts none.
	f.exec(t, "DELETE FROM public.org_feature_overrides WHERE feature_id = (SELECT id FROM public.feature_flags WHERE key = 'ask_dev')")
	f.exec(t, "DELETE FROM public.feature_flags WHERE key = 'ask_dev'")
	noAsk, err := f.census(statements["stmt3"])
	if err != nil || asInt(t, noAsk, "c8_deny_mirror") != 0 {
		t.Fatalf("stmt3 with the ask_dev flag row missing: c8 %v %v", noAsk["c8_deny_mirror"], err)
	}
	record("stmt3 c8_deny_mirror=0 with the ask_dev flag row missing")
	const askRowTest = " AND a_present) AS c8_deny_mirror"
	if !strings.Contains(statements["stmt3"], askRowTest) {
		t.Fatalf("plant: the stmt3 text does not hold %q", askRowTest)
	}
	planted, err := f.census(strings.Replace(statements["stmt3"], askRowTest, ") AS c8_deny_mirror", -1))
	if err != nil || asInt(t, planted, "c8_deny_mirror") == 0 {
		t.Fatalf("plant \"drop the ask_dev flag-row condition of the deny mirror\": c8 %v %v", planted["c8_deny_mirror"], err)
	}
	record("plant \"drop the ask_dev flag-row condition of the deny mirror\" moves c8_deny_mirror to %d", asInt(t, planted, "c8_deny_mirror"))

	for _, expected := range []string{"gate stmt0", "gate stmt1", "gate stmt2", "gate stmt3", "gate stmt4", "control stmt1", "control stmt2",
		"stmt3 counts equal the engine", "control stmt3", "stmt4 bundles_total", "plant \"drop the ask_dev expiry test\"",
		"plant \"drop the zero rule\"", "plant \"read a number that rounds to zero as truthy\"", "plant \"drop the NUL guard\"",
		"plant \"count an organization once per source\"", "plant \"miss the array form of a bundle\"",
		"plant \"drop the no-ask-row condition of the deny mirror\"", "plant \"drop the expired-row condition of the deny arm\"",
		"plant \"drop the legacy-flag test of the key-holder count\"", "plant \"drop the bundle NUL guard\"",
		"plant \"drop the legacy-flag test of the bundle count\"", "c10_legacy_off_orgs=", "c8_deny_mirror=0 with the ask_dev flag row missing",
		"plant \"drop the ask_dev flag-row condition of the deny mirror\""} {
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
