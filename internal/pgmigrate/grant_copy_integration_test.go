//go:build integration

package pgmigrate_test

import (
	"context"
	"encoding/json"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate"
)

// CHAOS-14804: the revision that copies the legacy agent_context_runtime grant to ask_dev. Every organization here is a
// synthetic row seeded by the cell; no value comes from production.

const grantCopyRevision = pgmigrate.GrantCopyRevision

const (
	legacyKey = "agent_context_runtime"
	askKey    = "ask_dev"
)

type grantOrg struct {
	slug, legacy, ask, licLegacy, licAsk, managedBy, license string
}

type grantFixture struct {
	uri       string
	conn      *pgx.Conn
	baseline  pgmigrate.Baseline
	walk      []pgmigrate.ChainFile
	previous  string
	migration string
	notices   []string
}

func newGrantFixture(t *testing.T) *grantFixture {
	t.Helper()
	chain, err := pgmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	at := -1
	for i, file := range chain {
		if file.Revision == grantCopyRevision {
			at = i
		}
	}
	if at < 1 {
		t.Fatalf("the chain has no revision %s that copies the legacy ask_dev grant", grantCopyRevision)
	}
	baseline, err := pgmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	f := &grantFixture{baseline: baseline, walk: chain[:at+1], previous: chain[at-1].Revision, migration: chain[at].SQL}
	f.uri = newDownInstance(t).at(t, at)
	config, err := pgx.ParseConfig(f.uri)
	if err != nil {
		t.Fatal(err)
	}
	config.OnNotice = func(_ *pgconn.PgConn, notice *pgconn.Notice) { f.notices = append(f.notices, notice.Message) }
	f.conn, err = pgx.ConnectConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.conn.Close(context.Background()) })
	// The copy's classification has no tier path: it predates the owner rule that agent_context_runtime comes with a
	// paid plan. A min_tier above every tier these cells seed keeps the engine's tier path closed, so the cells compare
	// grants with grants; the copy reads min_tier only as a valid tier.
	f.exec(t, "UPDATE public.feature_flags SET min_tier = 'enterprise' WHERE key = $1", legacyKey)
	return f
}

func (f *grantFixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := f.conn.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%v: %s", err, sql)
	}
}

func (f *grantFixture) lines(t *testing.T, query string) string {
	t.Helper()
	rows, err := f.conn.Query(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(got, "\n")
}

func (f *grantFixture) upgrade() error {
	_, err := pgmigrate.Upgrade(context.Background(), f.conn, f.baseline, f.walk)
	return err
}

func (f *grantFixture) flagID(t *testing.T, key string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := f.conn.QueryRow(context.Background(), "SELECT id FROM public.feature_flags WHERE key = $1", key).Scan(&id); err != nil {
		t.Fatalf("feature flag %s: %v", key, err)
	}
	return id
}

func (f *grantFixture) override(t *testing.T, org, flag uuid.UUID, state string) {
	t.Helper()
	if state == "" {
		return
	}
	var expires any
	if strings.HasPrefix(state, "expired") {
		expires = time.Now().Add(-time.Hour)
	}
	enabled := state == "on" || state == "expired-on"
	f.exec(t, `INSERT INTO public.org_feature_overrides (id, org_id, feature_id, is_enabled, expires_at, config, reason, created_at, updated_at)
VALUES (gen_random_uuid(), $1, $2, $3, $4::timestamptz, '{"cell": "grant-copy"}'::json, 'grant copy cell', now(), now())`, org, flag, enabled, expires)
}

func (o grantOrg) licenseText() string {
	if o.license != "" {
		return o.license
	}
	if o.licLegacy == "" && o.licAsk == "" && o.managedBy == "" {
		return ""
	}
	parts := []string{`"git_sync": true`}
	if o.licLegacy != "" {
		parts = append(parts, `"agent_context_runtime": `+o.licLegacy)
	}
	if o.licAsk != "" {
		parts = append(parts, `"ask_dev": `+o.licAsk)
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// seed writes one organization with the overrides and the license row its fields name and returns its id.
func (f *grantFixture) seed(t *testing.T, o grantOrg) uuid.UUID {
	t.Helper()
	org := uuid.New()
	f.exec(t, "INSERT INTO public.organizations (id, slug, name) VALUES ($1, $2, $3)", org, o.slug+"-"+org.String()[:8], "Grant copy "+o.slug)
	f.override(t, org, f.flagID(t, legacyKey), o.legacy)
	f.override(t, org, f.flagID(t, askKey), o.ask)
	if text := o.licenseText(); text != "" {
		managed := o.managedBy
		if managed == "" {
			managed = "stripe"
		}
		f.exec(t, `INSERT INTO public.org_licenses (id, org_id, tier, features_override, managed_by, created_at, updated_at)
VALUES (gen_random_uuid(), $1, 'team', $2::json, $3, now(), now())`, org, text, managed)
	}
	return org
}

func (f *grantFixture) bundle(t *testing.T, key, features string) {
	t.Helper()
	f.exec(t, `INSERT INTO public.feature_bundles (id, key, name, description, features, created_at, updated_at)
VALUES (gen_random_uuid(), $1, $1, NULL, $2::json, now(), now())`, key, features)
}

// snapshot is every row the copy may read or write, as text, in a fixed order.
func (f *grantFixture) snapshot(t *testing.T) string {
	t.Helper()
	return strings.Join([]string{
		f.lines(t, `SELECT 'ov|' || concat_ws('|', id, org_id, feature_id, is_enabled, coalesce(expires_at::text, '-'), config::text, coalesce(reason, '-'), updated_at::text) FROM public.org_feature_overrides ORDER BY 1`),
		f.lines(t, `SELECT 'lic|' || concat_ws('|', org_id, features_override::text, updated_at::text) FROM public.org_licenses ORDER BY 1`),
		f.lines(t, `SELECT 'bundle|' || concat_ws('|', key, features::text, updated_at::text) FROM public.feature_bundles ORDER BY 1`),
		f.lines(t, `SELECT 'flag|' || concat_ws('|', key, is_enabled, min_tier) FROM public.feature_flags ORDER BY 1`),
	}, "\n")
}

func (f *grantFixture) requireRefusedWithNothingChanged(t *testing.T, want ...string) {
	t.Helper()
	before := f.snapshot(t)
	for attempt := 1; attempt <= 2; attempt++ {
		err := f.upgrade()
		if err == nil {
			t.Fatalf("attempt %d: the copy ran over a state it must refuse", attempt)
		}
		for _, text := range want {
			if !strings.Contains(err.Error(), text) {
				t.Errorf("attempt %d: error %q does not hold %q", attempt, err, text)
			}
		}
		if strings.Contains(err.Error(), "CONTEXT") {
			t.Errorf("attempt %d: the refusal prints a CONTEXT line: %q", attempt, err)
		}
		if got := f.snapshot(t); got != before {
			t.Fatalf("attempt %d: the refused copy changed rows:\n got %s\nwant %s", attempt, got, before)
		}
		if got := alembicVersions(t, f.uri); strings.Join(got, ",") != "0066,"+f.previous {
			t.Fatalf("attempt %d: alembic_version %v after the refusal, want 0066 and %s", attempt, got, f.previous)
		}
	}
}

func (f *grantFixture) overrideRows(t *testing.T, org uuid.UUID, key string) string {
	t.Helper()
	return f.lines(t, `SELECT concat_ws('|', o.is_enabled, coalesce(o.expires_at::text, '-'), o.config::text, coalesce(o.reason, '-'))
FROM public.org_feature_overrides o JOIN public.feature_flags f ON f.id = o.feature_id
WHERE o.org_id = '`+org.String()+`' AND f.key = '`+key+`'`)
}

func (f *grantFixture) licenseText(t *testing.T, org uuid.UUID) string {
	t.Helper()
	return f.lines(t, "SELECT features_override::text FROM public.org_licenses WHERE org_id = '"+org.String()+"'")
}

func (f *grantFixture) requireHead(t *testing.T) {
	t.Helper()
	if got := alembicVersions(t, f.uri); strings.Join(got, ",") != "0066,"+grantCopyRevision {
		t.Fatalf("alembic_version %v, want 0066 and %s", got, grantCopyRevision)
	}
}

func TestGrantCopyMigrationCopiesOverrideRow(t *testing.T) {
	f := newGrantFixture(t)
	org := f.seed(t, grantOrg{slug: "ov", legacy: "on"})
	before := f.overrideRows(t, org, legacyKey)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	f.requireHead(t)
	if got := f.overrideRows(t, org, askKey); got != before {
		t.Fatalf("the ask_dev override row is not the legacy row: got %q want %q", got, before)
	}
	if got := f.overrideRows(t, org, legacyKey); got != before {
		t.Fatalf("the legacy row changed: got %q want %q", got, before)
	}
}

func TestGrantCopyMigrationCopiesLicenseJSON(t *testing.T) {
	f := newGrantFixture(t)
	org := f.seed(t, grantOrg{slug: "lic", licLegacy: "true", managedBy: "stripe"})
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	got := f.licenseText(t, org)
	for _, want := range []string{`"git_sync": true`, `"agent_context_runtime": true`, `"ask_dev": true`} {
		if !strings.Contains(got, want) {
			t.Fatalf("features_override %s does not hold %s", got, want)
		}
	}
}

func TestGrantCopyMigrationCopiesBundleFeatures(t *testing.T) {
	f := newGrantFixture(t)
	f.bundle(t, "cell-list", `["git_sync", "agent_context_runtime"]`)
	f.bundle(t, "cell-object", `{"agent_context_runtime": true, "git_sync": true}`)
	f.bundle(t, "cell-both", `["agent_context_runtime", "ask_dev"]`)
	f.bundle(t, "cell-none", `["git_sync"]`)
	f.bundle(t, "cell-scalar", `"agent_context_runtime"`)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	want := map[string]string{
		"cell-list":   `["git_sync", "agent_context_runtime", "ask_dev"]`,
		"cell-object": `{"agent_context_runtime": true, "git_sync": true, "ask_dev": true}`,
		"cell-both":   `["agent_context_runtime", "ask_dev"]`,
		"cell-none":   `["git_sync"]`,
		"cell-scalar": `"agent_context_runtime"`,
	}
	for key, features := range want {
		var got string
		if err := f.conn.QueryRow(context.Background(), "SELECT features::text FROM public.feature_bundles WHERE key = $1", key).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !sameJSON(t, got, features) {
			t.Errorf("bundle %s features %s, want %s", key, got, features)
		}
	}
}

// sameJSON compares two JSON texts as values: the jsonb round trip may reorder object keys.
func sameJSON(t *testing.T, got, want string) bool {
	t.Helper()
	var a, b any
	if err := json.Unmarshal([]byte(got), &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(want), &b); err != nil {
		t.Fatal(err)
	}
	return reflect.DeepEqual(a, b)
}

func TestGrantCopyMigrationTwiceRunWritesNothingTheSecondTime(t *testing.T) {
	f := newGrantFixture(t)
	f.seed(t, grantOrg{slug: "ov", legacy: "on"})
	f.seed(t, grantOrg{slug: "lic", licLegacy: "true"})
	f.bundle(t, "cell-list", `["git_sync", "agent_context_runtime"]`)
	f.bundle(t, "cell-object", `{"agent_context_runtime": true}`)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	if !strings.Contains(strings.Join(f.notices, "\n"), "1 override row(s), 1 license JSON row(s), 2 bundle(s) written") {
		t.Fatalf("the first run wrote an unexpected set: %q", f.notices)
	}
	after := f.snapshot(t)
	f.notices = nil
	f.exec(t, f.migration)
	if got := f.snapshot(t); got != after {
		t.Fatalf("the second run changed rows:\n got %s\nwant %s", got, after)
	}
	if !strings.Contains(strings.Join(f.notices, "\n"), "0 override row(s), 0 license JSON row(s), 0 bundle(s) written") {
		t.Fatalf("the second run wrote rows: %q", f.notices)
	}
}

func TestGrantCopyMigrationRefusesExplicitAskDevDenyOverride(t *testing.T) {
	f := newGrantFixture(t)
	f.seed(t, grantOrg{slug: "ok", legacy: "on"})
	f.seed(t, grantOrg{slug: "deny", legacy: "on", ask: "off"})
	f.requireRefusedWithNothingChanged(t, "1 organization(s) hold the legacy grant and an explicit ask_dev deny")
}

func TestGrantCopyMigrationRefusesExplicitAskDevDenyLicenseJSON(t *testing.T) {
	f := newGrantFixture(t)
	f.seed(t, grantOrg{slug: "deny", licLegacy: "true", licAsk: "false"})
	f.requireRefusedWithNothingChanged(t, "explicit ask_dev deny")
}

func TestGrantCopyMigrationRefusesExpiredAskDevRowOnOverridePath(t *testing.T) {
	for _, state := range []string{"expired-on", "expired-off"} {
		t.Run(state, func(t *testing.T) {
			f := newGrantFixture(t)
			f.seed(t, grantOrg{slug: "ok", legacy: "on"})
			f.seed(t, grantOrg{slug: "lapsed", legacy: "on", ask: state})
			f.requireRefusedWithNothingChanged(t, "1 organization(s) hold the legacy grant on an override and an expired ask_dev override row")
		})
	}
}

// Arm (e): a legacy deny with an expired ask_dev row cannot be mirrored (unique key) and a sync would then give ask_dev.
func TestGrantCopyMigrationRefusesADenyOverrideWithAnExpiredAskDevRow(t *testing.T) {
	for _, state := range []string{"expired-on", "expired-off"} {
		t.Run(state, func(t *testing.T) {
			f := newGrantFixture(t)
			f.seed(t, grantOrg{slug: "ok", legacy: "on"})
			f.seed(t, grantOrg{slug: "lapsed-deny", legacy: "off", licLegacy: "true", ask: state})
			f.requireRefusedWithNothingChanged(t, "1 organization(s) hold a legacy deny override and an expired ask_dev override row")
		})
	}
}

func TestGrantCopyMigrationRefusesWhenAskDevFlagMissingOrDisabled(t *testing.T) {
	for name, plant := range map[string]string{
		"disabled": "UPDATE public.feature_flags SET is_enabled = false WHERE key = 'ask_dev'",
		"missing":  "DELETE FROM public.feature_flags WHERE key = 'ask_dev'",
	} {
		t.Run(name, func(t *testing.T) {
			f := newGrantFixture(t)
			f.seed(t, grantOrg{slug: "ov", legacy: "on"})
			f.exec(t, plant)
			f.requireRefusedWithNothingChanged(t, "the ask_dev feature flag is missing or disabled")
		})
	}
}

// nulEscape is the six-character JSON escape for NUL; the json column keeps it as text.
const nulEscape = "\\" + "u0000"

func TestGrantCopyMigrationRefusesAStoredNULEscapeInFeaturesOverride(t *testing.T) {
	f := newGrantFixture(t)
	f.seed(t, grantOrg{slug: "ov", legacy: "on"})
	f.seed(t, grantOrg{slug: "nul", license: "{\"agent_context_runtime\": \"a" + nulEscape + "b\"}"})
	f.requireRefusedWithNothingChanged(t, "1 org_licenses row(s) and 0 feature_bundles row(s) hold a NUL escape in their JSON")
}

func TestGrantCopyMigrationRefusesAStoredNULEscapeInABundle(t *testing.T) {
	f := newGrantFixture(t)
	f.seed(t, grantOrg{slug: "ov", legacy: "on"})
	f.bundle(t, "nul", "[\"agent_context_runtime\", \"a"+nulEscape+"b\"]")
	f.requireRefusedWithNothingChanged(t, "0 org_licenses row(s) and 1 feature_bundles row(s) hold a NUL escape in their JSON")
}

func TestGrantCopyMigrationSkipsExpiredLegacyOverride(t *testing.T) {
	f := newGrantFixture(t)
	f.seed(t, grantOrg{slug: "expired", legacy: "expired-on"})
	before := f.snapshot(t)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	if got := f.snapshot(t); got != before {
		t.Fatalf("an expired legacy override was copied:\n got %s\nwant %s", got, before)
	}
}

func TestGrantCopyMigrationSkipsLegacyDisabledOverride(t *testing.T) {
	f := newGrantFixture(t)
	org := f.seed(t, grantOrg{slug: "off", legacy: "off", licLegacy: "true"})
	legacyBefore, licenseBefore := f.overrideRows(t, org, legacyKey), f.licenseText(t, org)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	if got := f.overrideRows(t, org, legacyKey); got != legacyBefore {
		t.Fatalf("the legacy deny override changed: got %q want %q", got, legacyBefore)
	}
	if got := f.licenseText(t, org); !sameJSON(t, got, `{"git_sync": true, "agent_context_runtime": true, "ask_dev": true}`) {
		t.Fatalf("the license JSON does not carry the legacy value as ask_dev: got %q (was %q)", got, licenseBefore)
	}
	if got := f.overrideRows(t, org, askKey); got != legacyBefore {
		t.Fatalf("the ask_dev row is not a deny copy of the legacy deny: got %q want %q", got, legacyBefore)
	}
	if now := f.decisions(t, org); now.ask || now.legacy {
		t.Fatalf("a legacy deny opened after the copy: %+v", now)
	}
}

// A Stripe sync stores a plan bundle's legacy key as ask_dev in org_licenses.features_override. An organization whose admin
// denied the legacy grant on an override must stay denied after the copy and that sync. The rewrite here is a stand-in
// UPDATE: the real rewrite functions are unexported in internal/api/billing, where TestSyncRewriteKeepsAMirroredLegacyDenyDenied
// runs them (addBundleFeatureKeys, setPlanFeatureFlags) through the real licensing.LoadState and Decide.
func TestGrantCopyMigrationKeepsALegacyDenyOverrideDeniedAfterASync(t *testing.T) {
	f := newGrantFixture(t)
	org := f.seed(t, grantOrg{slug: "deny", legacy: "off", licLegacy: "true", managedBy: "stripe"})
	f.bundle(t, "cell-plan", `["git_sync", "agent_context_runtime"]`)
	if was := f.decisions(t, org); was.ask || was.legacy {
		t.Fatalf("setup: the organization is not denied today: %+v", was)
	}
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	f.exec(t, `UPDATE public.org_licenses SET features_override = '{"git_sync": true, "ask_dev": true}'::json, updated_at = now() WHERE org_id = $1`, org)
	if now := f.decisions(t, org); now.ask || now.legacy {
		t.Fatalf("the sync opened a denied organization: %+v", now)
	}
}

func TestGrantCopyMigrationLeavesAllOtherOrgsUntouched(t *testing.T) {
	f := newGrantFixture(t)
	askOnly := f.seed(t, grantOrg{slug: "ask-only", ask: "on"})
	neither := f.seed(t, grantOrg{slug: "neither"})
	other := f.seed(t, grantOrg{slug: "other-license", license: `{"git_sync": true}`})
	f.seed(t, grantOrg{slug: "copy", legacy: "on"})
	keep := map[uuid.UUID]string{}
	for _, org := range []uuid.UUID{askOnly, neither, other} {
		keep[org] = f.lines(t, "SELECT 'ov|' || concat_ws('|', id, feature_id, is_enabled) FROM public.org_feature_overrides WHERE org_id = '"+org.String()+"' UNION ALL SELECT 'lic|' || features_override::text || updated_at::text FROM public.org_licenses WHERE org_id = '"+org.String()+"' ORDER BY 1")
	}
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	for org, want := range keep {
		got := f.lines(t, "SELECT 'ov|' || concat_ws('|', id, feature_id, is_enabled) FROM public.org_feature_overrides WHERE org_id = '"+org.String()+"' UNION ALL SELECT 'lic|' || features_override::text || updated_at::text FROM public.org_licenses WHERE org_id = '"+org.String()+"' ORDER BY 1")
		if got != want {
			t.Errorf("an organization the copy has no business with changed:\n got %s\nwant %s", got, want)
		}
	}
}

func TestGrantCopyMigrationHandlesNonObjectLicenseJSON(t *testing.T) {
	f := newGrantFixture(t)
	for i, text := range []string{"[]", "\"x\"", "5", "null", "true"} {
		f.seed(t, grantOrg{slug: "scalar" + string(rune('a'+i)), license: text})
	}
	before := f.snapshot(t)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	if got := f.snapshot(t); got != before {
		t.Fatalf("a non-object license JSON was changed:\n got %s\nwant %s", got, before)
	}
}

func TestGrantCopyMigrationHandlesHugeNumberJSON(t *testing.T) {
	f := newGrantFixture(t)
	org := f.seed(t, grantOrg{slug: "huge", licLegacy: "1e10000"})
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	if !f.askIsLegacyValue(t, org) {
		t.Fatalf("features_override %s does not hold the legacy value as ask_dev", f.licenseText(t, org))
	}
	if now := f.decisions(t, org); !now.ask || !now.legacy {
		t.Fatalf("a huge legacy number is not an allow on both keys after the copy: %+v", now)
	}
}

// askIsLegacyValue reports whether the license JSON of the organization holds ask_dev with the legacy key's value.
func (f *grantFixture) askIsLegacyValue(t *testing.T, org uuid.UUID) bool {
	t.Helper()
	var same bool
	if err := f.conn.QueryRow(context.Background(), `SELECT coalesce((features_override::jsonb -> 'ask_dev') = (features_override::jsonb -> 'agent_context_runtime'), false)
FROM public.org_licenses WHERE org_id = $1`, org).Scan(&same); err != nil {
		t.Fatal(err)
	}
	return same
}

// R-A: the license copy writes the legacy VALUE, so Go decides ask_dev exactly as it decides the legacy key: a value that
// is false in Go (1e-400 rounds to 0, false, 0) stays a deny, a true stays an allow, and an override with an expiry over a
// license allow leaves ask_dev allowed from the license after the override lapses.
func TestGrantCopyMigrationCopiesTheLegacyLicenseValueNotTrue(t *testing.T) {
	f := newGrantFixture(t)
	values := []struct {
		text    string
		allowed bool
	}{{"1e-400", false}, {"-1e-400", false}, {"false", false}, {"0", false}, {"true", true}}
	orgs := make([]uuid.UUID, len(values))
	for i, value := range values {
		orgs[i] = f.seed(t, grantOrg{slug: "value", licLegacy: value.text, managedBy: "manual"})
	}
	lapse := time.Now().Add(time.Hour)
	masked := map[bool]uuid.UUID{}
	for _, enabled := range []bool{true, false} {
		org := f.seed(t, grantOrg{slug: "masked", licLegacy: "true", managedBy: "manual"})
		f.exec(t, `INSERT INTO public.org_feature_overrides (id, org_id, feature_id, is_enabled, expires_at, config, reason, created_at, updated_at)
VALUES (gen_random_uuid(), $1, $2, $3, $4::timestamptz, '{"cell": "grant-copy"}'::json, 'grant copy cell', now(), now())`, org, f.flagID(t, legacyKey), enabled, lapse)
		masked[enabled] = org
	}
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	for i, value := range values {
		if !f.askIsLegacyValue(t, orgs[i]) {
			t.Errorf("license %s: ask_dev is not the legacy value: %s", value.text, f.licenseText(t, orgs[i]))
		}
		if now := f.decisions(t, orgs[i]); now.ask != value.allowed || now.legacy != value.allowed {
			t.Errorf("license %s: decisions %+v, want both %v", value.text, now, value.allowed)
		}
	}
	for enabled, org := range masked {
		if later := f.decisionsAt(t, org, lapse.Add(time.Hour)); !later.ask || !later.legacy {
			t.Errorf("legacy override enabled=%v over a license allow: after it lapses %+v, want both allowed", enabled, later)
		}
	}
}

// R-B, arm (f): with the agent_context_runtime flag missing or disabled the legacy decision is closed, and copying the key
// (or the sync storing it as ask_dev) would open ask_dev; the copy refuses while any holder of the legacy key remains.
func TestGrantCopyMigrationRefusesWhenTheLegacyFlagIsUnusableAndAKeyHolderRemains(t *testing.T) {
	const (
		disable = "UPDATE public.feature_flags SET is_enabled = false WHERE key = 'agent_context_runtime'"
		remove  = "DELETE FROM public.feature_flags WHERE key = 'agent_context_runtime'"
	)
	type refusalCase struct {
		name   string
		plant  string
		org    grantOrg
		bundle string
		want   string
	}
	for _, c := range []refusalCase{
		{name: "disabled-override", plant: disable, org: grantOrg{slug: "leg-ov", legacy: "on"}, want: "1 organization(s) and 0 feature_bundles row(s)"},
		{name: "disabled-license", plant: disable, org: grantOrg{slug: "leg-lic", licLegacy: "true"}, want: "1 organization(s) and 0 feature_bundles row(s)"},
		{name: "disabled-license-false", plant: disable, org: grantOrg{slug: "leg-lic-false", licLegacy: "false"}, want: "1 organization(s) and 0 feature_bundles row(s)"},
		{name: "disabled-bundle", plant: disable, bundle: `["git_sync", "agent_context_runtime"]`, want: "0 organization(s) and 1 feature_bundles row(s)"},
		{name: "missing-license", plant: remove, org: grantOrg{slug: "leg-lic", licLegacy: "true"}, want: "1 organization(s) and 0 feature_bundles row(s)"},
		{name: "missing-bundle", plant: remove, bundle: `{"agent_context_runtime": true}`, want: "0 organization(s) and 1 feature_bundles row(s)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newGrantFixture(t)
			if c.org.slug != "" {
				f.seed(t, c.org)
			}
			if c.bundle != "" {
				f.bundle(t, "cell-legacy", c.bundle)
			}
			f.exec(t, c.plant)
			f.requireRefusedWithNothingChanged(t, c.want, "the agent_context_runtime feature flag is missing or disabled")
		})
	}
	t.Run("disabled-no-holder", func(t *testing.T) {
		f := newGrantFixture(t)
		f.seed(t, grantOrg{slug: "ask-only", ask: "on"})
		f.exec(t, disable)
		if err := f.upgrade(); err != nil {
			t.Fatalf("the copy refused with no holder of the legacy key: %v", err)
		}
	})
}

func TestGrantCopyMigrationRevisionRefusesToGoDown(t *testing.T) {
	f := newGrantFixture(t)
	f.seed(t, grantOrg{slug: "ov", legacy: "on"})
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	before := schemaShape(t, f.uri)
	code, _, stderr := goDowngrade(t, f.uri, f.previous)
	if code == cli.ExitOK || !strings.Contains(stderr, "cannot be reverted") {
		t.Fatalf("downgrade to %s: exit %d stderr %s, want a refusal that names the copy", f.previous, code, stderr)
	}
	if got := schemaShape(t, f.uri); got != before {
		t.Fatalf("the refused downgrade changed the schema:\n%s", shapeDiff(before, got))
	}
}

// halfMinDenormal is 2^-1075 scaled by 10^324, exactly (5^1075 / 10^751; TestHalfMinDenormalIsFiveToThe1075 checks it). A
// license number of that value times 10^-324 ties between 0 and the smallest float64 and rounds to 0 (even), so Go reads it
// as false; one more digit above it reads as true. A constant: a package-level initializer call is a side effect the shard
// planner refuses.
const halfMinDenormal = "2.4703282292062327208828439643411068618252990130716238221279284125033775363510437593264991818081799618989828234772285886546332835517796989819938739800539093906315035659515570226392290858392449105184435931802849936536152500319370457678249219365623669863658480757001585769269903706311928279558551332927834338409351978015531246597263579574622766465272827220056374006485499977096599470454020828166226237857393450736339007967761930577506740176324673600968951340535537458516661134223766678604162159680461914467291840300530057530849048765391711386591646239524912623653881879636239373280423891018672348497668235089863388587925628302755995657524455507255189313690836254779186948667994968324049705821028513185451396213837722826145437693412532098591327667236328125"

func TestHalfMinDenormalIsFiveToThe1075(t *testing.T) {
	digits := new(big.Int).Exp(big.NewInt(5), big.NewInt(1075), nil).String()
	if want := digits[:1] + "." + digits[1:]; halfMinDenormal != want {
		t.Fatal("halfMinDenormal is not 5^1075 / 10^751")
	}
	if got, _ := strconv.ParseFloat(halfMinDenormal+"e-324", 64); got != 0 {
		t.Fatalf("the tie parses to %v, want 0", got)
	}
	if got, _ := strconv.ParseFloat(halfMinDenormal+"1e-324", 64); got == 0 {
		t.Fatal("one digit above the tie parses to 0")
	}
}

// grantMatrix is the state matrix of both decision cells: every shape of the two keys the engine tells apart.
var grantMatrix = []grantOrg{
	{slug: "a-override", legacy: "on"},
	{slug: "b-license", licLegacy: "true", managedBy: "stripe"},
	{slug: "c-both-ok", licLegacy: "true", ask: "on"},
	{slug: "d-deny-override", legacy: "on", ask: "off"},
	{slug: "e-expired-on", legacy: "on", ask: "expired-on"},
	{slug: "f-expired-off", legacy: "on", ask: "expired-off"},
	{slug: "g-deny-license", licLegacy: "true", licAsk: "false", managedBy: "manual"},
	{slug: "h-legacy-expired", legacy: "expired-on"},
	{slug: "i-legacy-off", legacy: "off", licLegacy: "true"},
	{slug: "j-string", licLegacy: "\"x\"", managedBy: "manual"},
	{slug: "k-zero", licLegacy: "0"},
	{slug: "l-zero-float", licLegacy: "0.0"},
	{slug: "m-empty-string", licLegacy: "\"\""},
	{slug: "n-empty-array", licLegacy: "[]"},
	{slug: "o-empty-object", licLegacy: "{}"},
	{slug: "p-null", licLegacy: "null"},
	{slug: "q-small", licLegacy: "1e-5"},
	{slug: "q2-tiny", licLegacy: "1e-400"},
	{slug: "q3-denormal", licLegacy: "5e-324"},
	{slug: "q4-under-half", licLegacy: "2.4e-324", managedBy: "manual"},
	{slug: "q5-over-half", licLegacy: "2.5e-324"},
	{slug: "q6-tie", licLegacy: halfMinDenormal + "e-324"},
	{slug: "q7-above-tie", licLegacy: halfMinDenormal + "1e-324"},
	{slug: "q8-tiny-ask", licLegacy: "true", licAsk: "1e-400"},
	{slug: "r-array", licLegacy: "[1]"},
	{slug: "s-huge", licLegacy: "1e10000"},
	{slug: "t-ask-only", licAsk: "true"},
	{slug: "u-both-sources", legacy: "on", licLegacy: "true"},
	{slug: "v-expired-license", legacy: "expired-on", licLegacy: "true", ask: "expired-on"},
	{slug: "w-array-license", license: "[]"},
	{slug: "x-scalar-license", license: "\"x\""},
	{slug: "z-legacy-off-ask-row", legacy: "off", ask: "on"},
	{slug: "zz-legacy-off-ask-expired", legacy: "off", ask: "expired-on"},
}

// refusalSlugs are the matrix organizations the copy refuses; the decision cell seeds the rest.
var refusalSlugs = map[string]bool{"d-deny-override": true, "e-expired-on": true, "f-expired-off": true, "g-deny-license": true, "q8-tiny-ask": true, "zz-legacy-off-ask-expired": true}

type decisionPair struct {
	legacy, ask bool
}

func (f *grantFixture) decisions(t *testing.T, org uuid.UUID) decisionPair {
	t.Helper()
	return f.decisionsAt(t, org, time.Now())
}

// decisionsAt is both decisions of the organization through the real engine, evaluated at the given time.
func (f *grantFixture) decisionsAt(t *testing.T, org uuid.UUID, at time.Time) decisionPair {
	t.Helper()
	decide := func(key string) licensing.Decision {
		state, err := licensing.LoadState(context.Background(), f.conn, org.String(), key, at)
		if err != nil {
			t.Fatal(err)
		}
		return licensing.Decide(key, state)
	}
	return decisionPair{legacy: decide(legacyKey).Allowed, ask: decide(askKey).Allowed}
}

// TestGrantCopyMigrationKeepsEveryDecisionForTheCopyableStates: through the real engine (licensing.LoadState and Decide),
// the legacy decision does not move, and ask_dev is allowed afterwards exactly when it or the legacy grant was before.
func TestGrantCopyMigrationKeepsEveryDecisionForTheCopyableStates(t *testing.T) {
	f := newGrantFixture(t)
	orgs := map[string]uuid.UUID{}
	for _, spec := range grantMatrix {
		if !refusalSlugs[spec.slug] {
			orgs[spec.slug] = f.seed(t, spec)
		}
	}
	before := map[string]decisionPair{}
	for slug, org := range orgs {
		before[slug] = f.decisions(t, org)
	}
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	copied := 0
	for slug, org := range orgs {
		was, now := before[slug], f.decisions(t, org)
		if now.legacy != was.legacy {
			t.Errorf("%s: the legacy decision moved from %v to %v", slug, was.legacy, now.legacy)
		}
		if want := was.ask || was.legacy; now.ask != want {
			t.Errorf("%s: ask_dev is %v after the copy, want %v (before: ask %v, legacy %v)", slug, now.ask, want, was.ask, was.legacy)
		}
		if was.legacy && !was.ask {
			copied++
		}
	}
	if copied == 0 {
		t.Fatal("the matrix holds no organization the copy has to write: the cell measures nothing")
	}
}
