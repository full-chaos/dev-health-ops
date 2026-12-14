//go:build integration

package adminops

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/admincli"
)

// `admin licenses keygen|create` and `admin bundles create|list|assign-plan|assign-org`
// are compared with the real Python verbs on one scripted session over real
// PostgreSQL: every step's exit code and stdout, and the rows left after it.
// Where Python prints an SQLAlchemy exception (a step marked dbError) the two
// sides are compared as "an Error: line, exit 1": Python's text carries the SQL
// statement and its parameters, which dho does not reproduce (named in the PR).

const (
	overrideOrg = "aaaaaaaa-0000-4000-8000-00000000000a"
)

// testSeed is the zero-seed test key of licensing.generator (never a real key).
var testSeed = base64.StdEncoding.EncodeToString(make([]byte, 32))

type bundleStep struct {
	args []string
	env  map[string]string
	// dbError marks a step whose Python failure is an SQLAlchemy exception.
	dbError bool
	// sql runs before the step (a seeding step: it prints nothing).
	sql  string
	seed bool
}

func vb(args ...string) bundleStep { return bundleStep{args: args} }

func dbErr(args ...string) bundleStep { return bundleStep{args: args, dbError: true} }

func withKey(key string, args ...string) bundleStep {
	return bundleStep{args: args, env: map[string]string{"LICENSE_PRIVATE_KEY": key}}
}

var bundleScript = []bundleStep{
	vb("licenses", "keygen"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-1", "--tier", "team"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-1", "--tier", "enterprise", "--duration-days", "30", "--org-name", "Acme é", "--contact-email", "billing@example.com"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "community", "--duration-days", "1_0"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", " 7 "),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "\u0661"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "\x1c1"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "\u00a05\u2003"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "0"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "-5"),
	// Python's integers are unbounded: these are signed (exp beyond 64 bits).
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "106751991167301"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "9223372036854775808"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "1"+strings.Repeat("0", 40)),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "-9223372036854775809"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "bogus"),
	withKey(testSeed, "licenses", "create", "--org-id", "org-2", "--tier", "team", "--duration-days", "many"),
	withKey(testSeed, "licenses", "create", "--tier", "team"),
	vb("licenses", "create", "--org-id", "org-1", "--tier", "team"),
	withKey("not base64 !!", "licenses", "create", "--org-id", "org-1", "--tier", "team"),
	withKey("AAAA", "licenses", "create", "--org-id", "org-1", "--tier", "team"),
	withKey("AAA", "licenses", "create", "--org-id", "org-1", "--tier", "team"),
	withKey("AAAA====", "licenses", "create", "--org-id", "org-1", "--tier", "team"),
	withKey("AAA=A", "licenses", "create", "--org-id", "org-1", "--tier", "team"),
	withKey("\u00e9AAAA", "licenses", "create", "--org-id", "org-1", "--tier", "team"),
	{args: []string{"bundles", "list"}, seed: true, sql: `INSERT INTO billing_plans (id, key, name, tier, is_active, display_order, created_at, updated_at) VALUES
(gen_random_uuid(), 'team-plan', 'Team', 'team', true, 1, now(), now()), (gen_random_uuid(), 'pro-plan', 'Pro', 'enterprise', true, 2, now(), now());
INSERT INTO organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at) VALUES ('` + overrideOrg + `', 'ov-org', 'Override', 'community', 'stripe', true, now(), now())`},
	vb("bundles", "list"),
	vb("bundles", "create", "--key", "core", "--name", "Core", "--features", "git_sync, work_items_sync ,,basic_analytics", "--description", "The core"),
	dbErr("bundles", "create", "--key", "core", "--name", "Core again", "--features", "git_sync"),
	vb("bundles", "create", "--key", "nofeat", "--name", "No features", "--features", ""),
	vb("bundles", "create", "--key", "uni", "--name", "Ünï 日本", "--features", "sso_saml"),
	vb("bundles", "create", "--key", "bad", "--name", "Bad", "--features", "git_sync,nope"),
	vb("bundles", "create", "--key", "bad", "--name", "Bad", "--features", "it's"),
	vb("bundles", "create", "--key", "bad", "--name", "Bad"),
	vb("bundles", "list"),
	vb("bundles", "assign-plan", "--bundle-key", "core", "--plan-key", "team-plan"),
	dbErr("bundles", "assign-plan", "--bundle-key", "core", "--plan-key", "team-plan"),
	vb("bundles", "assign-plan", "--bundle-key", "core", "--plan-key", "pro-plan"),
	vb("bundles", "assign-plan", "--bundle-key", "missing", "--plan-key", "team-plan"),
	vb("bundles", "assign-plan", "--bundle-key", "core", "--plan-key", "missing"),
	vb("bundles", "list"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "sso_saml", "--reason", "support ticket", "--expires-days", "30"),
	dbErr("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "sso_saml"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "sso_oidc", "--expires-days", "0"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "git_sync", "--expires-days", "-3"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "webhooks", "--expires-days", "1_0"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "no_such_feature"),
	dbErr("bundles", "assign-org", "--org-id", "not-a-uuid", "--feature-key", "api_access"),
	dbErr("bundles", "assign-org", "--org-id", "bbbbbbbb-0000-4000-8000-00000000000b", "--feature-key", "api_access"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "1000000000"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "999999999"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "2147483647"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "2147483648"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "-2147483648"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "-2147483649"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "9223372036854775808"),
	vb("bundles", "assign-org", "--org-id", overrideOrg, "--feature-key", "api_access", "--expires-days", "-"+"1"+strings.Repeat("0", 30)),
	dbErr("bundles", "assign-org", "--org-id", "{AAAAAAAA-0000-4000-8000-00000000000A}", "--feature-key", "work_graph", "--reason", "é"),
	dbErr("bundles", "assign-org", "--org-id", "urn:uuid:aaaaaaaa-0000-4000-8000-00000000000a", "--feature-key", "work_graph"),
	vb("bundles", "assign-org", "--org-id", "AAAAAAAA00004000800000000000000A", "--feature-key", "work_graph", "--reason", "é"),
	vb("bundles", "assign-org", "--org-id", "aaaa-aaaa0000-4000-8000-00000000000a", "--feature-key", "quadrant_analysis"),
}

type bundleResult struct {
	Args   []string `json:"args"`
	Exit   int      `json:"exit"`
	Stdout string   `json:"stdout"`
	State  string   `json:"state"`
}

var (
	expiresLine = regexp.MustCompile(`(?m)^  Expires: (\S+)$`)
)

// normalizeLicense turns a printed license (or key pair) into a stable, checked
// form: the payload with its random or clock-derived fields masked, and whether
// the signature verifies under the key the step signed with.
func normalizeLicense(t *testing.T, stdout, seedB64 string) string {
	t.Helper()
	text := strings.TrimSuffix(stdout, "\n")
	if strings.HasPrefix(text, "PUBLIC_KEY=") {
		lines := strings.Split(text, "\n")
		if len(lines) != 2 || !strings.HasPrefix(lines[1], "LICENSE_PRIVATE_KEY=") {
			return "malformed key pair output"
		}
		public, err1 := base64.StdEncoding.DecodeString(strings.TrimPrefix(lines[0], "PUBLIC_KEY="))
		seed, err2 := base64.StdEncoding.DecodeString(strings.TrimPrefix(lines[1], "LICENSE_PRIVATE_KEY="))
		if err1 != nil || err2 != nil || len(seed) != ed25519.SeedSize {
			return "malformed key pair output"
		}
		derived := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
		return fmt.Sprintf("key pair: public %d bytes, seed %d bytes, consistent=%v\n", len(public), len(seed), string(derived) == string(public))
	}
	parts := strings.Split(text, ".")
	if len(parts) != 2 || strings.ContainsAny(text, " \n") {
		return stdout
	}
	body, err1 := base64.StdEncoding.DecodeString(parts[0])
	signature, err2 := base64.StdEncoding.DecodeString(parts[1])
	seed, err3 := base64.StdEncoding.DecodeString(seedB64)
	if err1 != nil || err2 != nil || err3 != nil {
		return stdout
	}
	public := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	valid := ed25519.Verify(public, body, signature)
	var payload map[string]any
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return stdout
	}
	// exp can exceed 64 bits (Python's integers are unbounded): keep it exact.
	iat, _ := new(big.Int).SetString(payload["iat"].(json.Number).String(), 10)
	exp, _ := new(big.Int).SetString(payload["exp"].(json.Number).String(), 10)
	payload["lifetime_days"] = new(big.Int).Quo(new(big.Int).Sub(exp, iat), big.NewInt(86400)).String()
	for _, key := range []string{"iat", "exp", "license_id"} {
		payload[key] = "<masked>"
	}
	masked, _ := json.Marshal(payload)
	// The byte layout of the payload (key order, separators) is part of what a
	// verifier reads: keep it, with the masked fields' values replaced.
	layout := regexp.MustCompile(`"iat":\d+,"exp":\d+`).ReplaceAllString(string(body), `"iat":<n>,"exp":<n>`)
	layout = regexp.MustCompile(`"license_id":"[^"]*"`).ReplaceAllString(layout, `"license_id":"<uuid>"`)
	return fmt.Sprintf("signature valid=%v\nlayout %s\nfields %s\n", valid, layout, masked)
}

func (db *database) bundleState(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	collect := func(sql string) []string {
		rows, err := db.conn.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var text string
			if err := rows.Scan(&text); err != nil {
				t.Fatal(err)
			}
			out = append(out, text)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	state := map[string][]string{
		"bundles":   collect(`SELECT concat_ws('|', key, name, coalesce(description, '<null>'), features::text) FROM feature_bundles ORDER BY key`),
		"plans":     collect(`SELECT concat_ws('|', b.key, p.key) FROM plan_feature_bundles l JOIN feature_bundles b ON b.id = l.bundle_id JOIN billing_plans p ON p.id = l.plan_id ORDER BY 1`),
		"overrides": collect(`SELECT concat_ws('|', o.org_id::text, f.key, o.is_enabled::text, coalesce(round(extract(epoch FROM (o.expires_at - now())) / 86400)::text, '<null>'), o.config::text, coalesce(o.reason, '<null>')) FROM org_feature_overrides o JOIN feature_flags f ON f.id = o.feature_id ORDER BY 1`),
	}
	raw, _ := json.Marshal(state)
	return string(raw)
}

func bundleSession(t *testing.T) []bundleResult {
	t.Helper()
	db := startDatabase(t)
	ctx := context.Background()
	if _, err := db.conn.Exec(ctx, "TRUNCATE feature_bundles, plan_feature_bundles, billing_plans, org_feature_overrides, feature_flags, organizations CASCADE"); err != nil {
		t.Fatal(err)
	}
	if _, err := admincli.Seed(ctx, db.conn, time.Now); err != nil {
		t.Fatalf("seed feature flags: %v", err)
	}
	var out []bundleResult
	for _, s := range bundleScript {
		if s.seed {
			if _, err := db.conn.Exec(ctx, s.sql); err != nil {
				t.Fatalf("seed: %v", err)
			}
			out = append(out, bundleResult{Args: []string{"<seed>"}, State: db.bundleState(t)})
			continue
		}
		var code int
		var stdout string
		code, stdout = goVerbEnv(t, db, s.env, s.args)
		switch {
		case s.dbError && strings.HasPrefix(stdout, "Error: "):
			stdout = "Error: <database error>\n"
		case s.args[0] == "licenses":
			stdout = normalizeLicense(t, stdout, s.env["LICENSE_PRIVATE_KEY"])
		}
		stdout = maskExpiry(t, stdout)
		out = append(out, bundleResult{Args: s.args, Exit: code, Stdout: stdout, State: db.bundleState(t)})
	}
	return out
}

func compareBundles(t *testing.T, got, want []bundleResult, wantName string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d steps, %s has %d", len(got), wantName, len(want))
	}
	for index := range got {
		label := strings.Join(got[index].Args, " ")
		if got[index].Exit != want[index].Exit {
			t.Errorf("step %d (%s): exit %d, %s exit %d", index, label, got[index].Exit, wantName, want[index].Exit)
		}
		if got[index].Stdout != want[index].Stdout {
			t.Errorf("step %d (%s): stdout\n%s\n%s stdout\n%s", index, label, got[index].Stdout, wantName, want[index].Stdout)
		}
		if got[index].State != want[index].State {
			t.Errorf("step %d (%s): rows\n%s\n%s rows\n%s", index, label, got[index].State, wantName, want[index].State)
		}
	}
}

// The frozen build signed agent_context_runtime false at every tier (an explicit-purchase feature there); the owner
// rule "paid plans only" makes a team or enterprise license say true. acrTrue and acrFalse are its two spellings in a
// printed license's layout and fields lines (compact JSON).
const (
	acrTrue  = `"agent_context_runtime":true`
	acrFalse = `"agent_context_runtime":false`
)

// frozenAcrStdout is the named divergence of a printed license: a Go license of a team or enterprise tier must say
// agent_context_runtime true in its layout and its fields line (any other tier never), and the comparison reads both
// as false, so every other byte of the step still compares with the frozen output.
func frozenAcrStdout(t *testing.T, step bundleResult) string {
	t.Helper()
	if !strings.HasPrefix(step.Stdout, "signature valid=") {
		return step.Stdout
	}
	tier := ""
	for index, arg := range step.Args {
		if arg == "--tier" && index+1 < len(step.Args) {
			tier = strings.ToLower(step.Args[index+1])
		}
	}
	want := 0
	if tier == "team" || tier == "enterprise" {
		want = 2
	}
	if got := strings.Count(step.Stdout, acrTrue); got != want {
		t.Errorf("step %s: the printed license says agent_context_runtime true %d times, want %d", strings.Join(step.Args, " "), got, want)
	}
	return strings.ReplaceAll(step.Stdout, acrTrue, acrFalse)
}

// TestBundlesMatchTheFrozenPythonOutput runs the script and compares every step (exit, stdout, the rows
// left) with what the REAL `dev-hops admin licenses|bundles` verbs did. The answers were executed once on
// adminPythonBuild and are frozen in testdata/golden/bundles.json; the script is part of the golden's key. A printed license is stored in its normalized form
// (signature checked, fields masked), a key pair as its consistency: the golden holds no key or token.
func TestBundlesMatchTheFrozenPythonOutput(t *testing.T) {
	golden := adminGolden(t, "bundles", "0982edcbdbd30655d7f33f975ccb8e50794e9266aea1206400ba8342facfad56")
	script := make([]map[string]any, len(bundleScript))
	for index, s := range bundleScript {
		script[index] = map[string]any{"args": s.args, "env": s.env, "dbError": s.dbError, "sql": s.sql, "seed": s.seed}
	}
	input, err := json.Marshal(script)
	if err != nil {
		t.Fatal(err)
	}
	raw := adminProduce(t, golden, "bundles script", input)
	var frozen []bundleResult
	if err := json.Unmarshal(raw, &frozen); err != nil {
		t.Fatal(err)
	}
	got := bundleSession(t)
	twinned := 0
	for index := range got {
		if frozenStdout := frozenAcrStdout(t, got[index]); frozenStdout != got[index].Stdout {
			got[index].Stdout = frozenStdout
			twinned++
		}
	}
	if twinned == 0 {
		t.Fatal("no printed license held agent_context_runtime true: the named divergence set nothing aside")
	}
	compareBundles(t, got, frozen, "frozen Python")
	created, refused := 0, 0
	for _, item := range frozen {
		if strings.HasPrefix(item.Stdout, "Created") || strings.HasPrefix(item.Stdout, "Assigned") || strings.HasPrefix(item.Stdout, "signature valid=true") {
			created++
		}
		if strings.HasPrefix(item.Stdout, "Error: ") {
			refused++
		}
	}
	if created < 8 || refused < 8 {
		t.Fatalf("the golden has %d successes and %d refusals: it measures too little", created, refused)
	}
	golden.SkipDiff(t)
	golden.Finish(t)
}

// maskExpiry replaces the printed expiry by its distance from now in whole days,
// after checking its shape (an ISO 8601 UTC time with the +00:00 offset, the
// fraction only when it is not zero): a wrong date or layout stays visible.
func maskExpiry(t *testing.T, stdout string) string {
	t.Helper()
	return expiresLine.ReplaceAllStringFunc(stdout, func(line string) string {
		text := strings.TrimPrefix(line, "  Expires: ")
		moment, err := time.Parse("2006-01-02T15:04:05.999999999Z07:00", text)
		if err != nil || !strings.HasSuffix(text, "+00:00") || strings.Count(text, ".") > 1 {
			return "  Expires: <malformed " + text + ">"
		}
		if strings.Contains(text, ".") && len(text) != len("2006-01-02T15:04:05.000000+00:00") {
			return "  Expires: <malformed fraction " + text + ">"
		}
		days := int(math.Floor((time.Until(moment).Hours() + 12) / 24))
		return fmt.Sprintf("  Expires: <in %d days>", days)
	})
}
