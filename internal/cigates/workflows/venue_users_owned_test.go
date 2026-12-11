package workflows_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/platform/usersownedswitch"
)

// CHAOS-13356 (PR-V of CHAOS-13351): every venue and CI leg runs with users owned by auth-service, as prod does
// (deploy values.prod.yaml: phase 4, usersOwnedStage owned). No venue file may set AUTH_USERS_OWNED to false: not a
// compose value, an override default (${AUTH_USERS_OWNED:-false}), a one-shot `-e AUTH_USERS_OWNED=false`, a flag
// table row, or a secret file named false. The seed tool (`dho auth users-backfill -insert-only`) runs owned.
// The chart (deploy/helm) is out of this cell: its usersOwnedStage key is a retired no-op (CHAOS-13360).

// venueRoots are the trees that hold venues and CI legs: the compose files at the root, the CI scripts, overrides
// and tables, the drill scripts, the image build inputs and the workflows.
var venueRoots = []string{"ci", "scripts", "docker", ".github/workflows"}

// usersOwnedFalseRe matches AUTH_USERS_OWNED followed by a separator (=, :, a tab, quotes, spaces) and a value
// that is false: the literal, a ${AUTH_USERS_OWNED:-false} default, or a file path ending in /false.
var usersOwnedFalseRe = regexp.MustCompile(`AUTH_USERS_OWNED["']?[ \t]*[:=\t][ \t]*["']?(?:\$\{AUTH_USERS_OWNED:?-|\$[A-Za-z_{}]+/)?false\b`)

func usersOwnedFalseLines(text string) []int {
	var lines []int
	for i, line := range strings.Split(text, "\n") {
		if usersOwnedFalseRe.MatchString(line) {
			lines = append(lines, i+1)
		}
	}
	return lines
}

func TestUsersOwnedFalseMatcher(t *testing.T) {
	for _, line := range []string{
		`      AUTH_USERS_OWNED: "false"`,
		`  AUTH_USERS_OWNED: 'false'`,
		`      - AUTH_USERS_OWNED=${AUTH_USERS_OWNED:-false}`,
		`      AUTH_USERS_OWNED: ${AUTH_USERS_OWNED:-false}`,
		`run --rm --no-deps -e AUTH_DATABASE_URI -e AUTH_USERS_OWNED=false migrate auth users-backfill`,
		`    AUTH_DATABASE_SCHEMA="${SCHEMA}" AUTH_USERS_OWNED=false \`,
		"auth-service\tAUTH_USERS_OWNED\tfalse\tchart rule\t-",
		`    "AUTH_SESSION_READER_ROLES=$sec/readers" "AUTH_USERS_OWNED=$sec/false"`,
		`export AUTH_USERS_OWNED=false`,
	} {
		if !usersOwnedFalseRe.MatchString(line) {
			t.Errorf("the matcher misses a false setting: %q", line)
		}
	}
	for _, line := range []string{
		`      AUTH_USERS_OWNED: ${AUTH_USERS_OWNED:-true}`,
		`      AUTH_USERS_OWNED: "true"`,
		"auth-service\tAUTH_USERS_OWNED\ttrue\tprod\t-",
		`  expect_env U3 auth-service.yaml AUTH_USERS_OWNED true "U3"`,
		`  expect_env P3 auth-service.yaml AUTH_USERS_OWNED "" "phase 3"`,
	} {
		if usersOwnedFalseRe.MatchString(line) {
			t.Errorf("the matcher flags a line that does not set false: %q", line)
		}
	}
}

func venueFiles(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	tops, err := filepath.Glob(filepath.Join(root, "compose*.yml"))
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, tops...)
	files = append(files, filepath.Join(root, ".env.example"))
	for _, dir := range venueRoots {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", dir, err)
		}
	}
	sort.Strings(files)
	return files
}

func TestNoVenueSetsUsersOwnedFalse(t *testing.T) {
	root := repoRoot(t)
	files := venueFiles(t, root)
	seen := map[string]bool{}
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		rel, _ := filepath.Rel(root, path)
		seen[filepath.ToSlash(rel)] = true
		for _, n := range usersOwnedFalseLines(string(raw)) {
			t.Errorf("FAIL: %s:%d sets AUTH_USERS_OWNED to false; every venue runs users owned (CHAOS-13356)", filepath.ToSlash(rel), n)
		}
	}
	// Non-vacuity: the walk reached the venues that set the switch before CHAOS-13356.
	for _, want := range []string{"compose.yml", "ci/auth_corpus_external.acp.override.yml", "ci/auth_webproof_compose.override.yml",
		"ci/live_e2e_auth_stack.sh", "ci/live_e2e_auth_flags.tsv"} {
		if !seen[want] {
			t.Errorf("FAIL: the venue walk did not read %s", want)
		}
	}
}

// CHAOS-13356 reopen: unset is false (internal/api/usersowned FromLookup), so a go-api start that omits the switch runs
// users NOT owned, and the false-only scan above misses it. Every file that starts go-api (the `dho api` process, the
// image `api` smoke, the compose service) must set AUTH_USERS_OWNED to true.

// goAPIStartRe matches a line that starts go-api: the dho binary or the image tag with the api verb and a listener flag,
// or the compose command's --api-addr argument.
var goAPIStartRe = regexp.MustCompile(`(?:dho"?|"\$\{tag\}"|\$\{DHO_BIN\}"?)[ \t]+api[ \t]+--(?:api|http)-addr|^[ \t]*-[ \t]+--api-addr=`)

// usersOwnedTrueRe matches AUTH_USERS_OWNED set to true: the literal or a ${AUTH_USERS_OWNED:-true} default.
var usersOwnedTrueRe = regexp.MustCompile(`AUTH_USERS_OWNED["']?[ \t]*[:=][ \t]*["']?(?:\$\{AUTH_USERS_OWNED:?-)?true\b`)

// goAPIStartExempt names the go-api starts that run no auth path: the reason is the pin.
var goAPIStartExempt = map[string]string{
	"ci/check_go_containers.sh": "image smoke: starts `api` with no database and no auth-service, and asserts only the unmounted-path 404 and the security headers",
}

func TestGoAPIStartMatcher(t *testing.T) {
	for _, line := range []string{
		`  exec "${BIN_DIR}/dho" api --api-addr="${API_HOST}:${API_PORT}" --http-addr="127.0.0.1:${API_OPERATOR_PORT}"`,
		`    "${tag}" api --http-addr=:8080 --api-addr=:8000 >/dev/null`,
		`      - --api-addr=:8000`,
	} {
		if !goAPIStartRe.MatchString(line) {
			t.Errorf("the start matcher misses a go-api start: %q", line)
		}
	}
	for _, line := range []string{
		`  gh api "repos/${repo}/actions/runs"`,
		`api() { ${GH} api "$1"; }`,
		`    || die "dho api did not become ready"`,
	} {
		if goAPIStartRe.MatchString(line) {
			t.Errorf("the start matcher flags a line that starts nothing: %q", line)
		}
	}
	for _, line := range []string{
		`  export AUTH_USERS_OWNED=true`,
		`      AUTH_USERS_OWNED: ${AUTH_USERS_OWNED:-true}`,
		`      - AUTH_USERS_OWNED=true`,
	} {
		if !usersOwnedTrueRe.MatchString(line) {
			t.Errorf("the owned matcher misses a true setting: %q", line)
		}
	}
	for _, line := range []string{`  export AUTH_USERS_OWNED=false`, `# AUTH_USERS_OWNED is read here`, `  expect_env AUTH_USERS_OWNED "" "phase 3"`} {
		if usersOwnedTrueRe.MatchString(line) {
			t.Errorf("the owned matcher accepts a line that does not set true: %q", line)
		}
	}
}

func TestEveryVenueGoAPIStartSetsUsersOwned(t *testing.T) {
	root := repoRoot(t)
	started := map[string]bool{}
	for _, path := range venueFiles(t, root) {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		text := string(raw)
		var starts []int
		for i, line := range strings.Split(text, "\n") {
			if goAPIStartRe.MatchString(line) {
				starts = append(starts, i+1)
			}
		}
		if len(starts) == 0 {
			continue
		}
		started[rel] = true
		if _, ok := goAPIStartExempt[rel]; ok {
			continue
		}
		hasTrue := false
		for _, line := range strings.Split(text, "\n") {
			if usersOwnedTrueRe.MatchString(line) {
				hasTrue = true
				break
			}
		}
		if !hasTrue {
			t.Errorf("FAIL: %s:%d starts go-api and never sets AUTH_USERS_OWNED to true; unset is false, users not owned (CHAOS-13356)", rel, starts[0])
		}
	}
	for _, want := range []string{"compose.yml", "ci/run_live_backend_e2e.sh", "ci/check_go_containers.sh"} {
		if !started[want] {
			t.Errorf("FAIL: the start scan did not find a go-api start in %s", want)
		}
	}
}

// CHAOS-13356 (acp read): auth-service reads the same switch, and unset is false for it too (usersownedswitch.Parse),
// so an auth-service start that omits it runs users not owned. The starts outside the chart are the compose service and the
// live-e2e auth stack (its environment is the auth-service rows of ci/live_e2e_auth_flags.tsv). The chart venues
// (ci/check_auth_k8s.sh, ci/rehearse_auth_key_rotation_k3s.sh, ci/pdp_load_k3s.sh) render through deploy/helm at authService.phase 1 or 2,
// where the chart sets no AUTH_USERS_OWNED: that is the chart's phase ladder (AUTH_USERS_OWNED renders from phase 4), not this cell.

// composeUsersOwned reports whether the parsed environment of a compose service defaults AUTH_USERS_OWNED to true.
func composeUsersOwned(env map[string]*string) bool {
	v := env["AUTH_USERS_OWNED"]
	if v == nil {
		return false
	}
	lookup := func(string) (string, bool) { return expandDefaults(*v, nil), true }
	return usersownedswitch.Parse(lookup) == usersownedswitch.ClassOwned
}

func withKey(env map[string]*string, key, value string) map[string]*string {
	out := map[string]*string{}
	for k, v := range env {
		out[k] = v
	}
	out[key] = &value
	return out
}

func withoutKey(env map[string]*string, key string) map[string]*string {
	out := withKey(env, key, "")
	delete(out, key)
	return out
}

func authFlagsRowOwned(tsv string) bool {
	for _, line := range strings.Split(tsv, "\n") {
		if strings.HasPrefix(line, "auth-service\tAUTH_USERS_OWNED\ttrue\t") {
			return true
		}
	}
	return false
}

// helmVenueRe matches a CI script line that installs the chart's auth-service image (every helm venue sets it with --set).
var helmVenueRe = regexp.MustCompile(`--set[ \t]+"?authService\.image\.repository=`)

const helmVenueReason = "chart renders no AUTH_USERS_OWNED below phase 4"

// helmVenueExempt lists the helm venues that start auth-service below phase 4.
var helmVenueExempt = map[string]string{
	"ci/check_auth_k8s.sh":                 helmVenueReason,
	"ci/pdp_load_k3s.sh":                   helmVenueReason,
	"ci/rehearse_auth_key_rotation_k3s.sh": helmVenueReason,
	"ci/auth_owner_move_k3s.sh":            helmVenueReason,
}

// unlistedHelmVenues returns, sorted, the CI scripts (rel path -> text) that install auth-service from the chart from the chart
// and are not in helmVenueExempt.
func unlistedHelmVenues(texts map[string]string) []string {
	var out []string
	for rel, text := range texts {
		if _, ok := helmVenueExempt[rel]; ok || !helmVenueRe.MatchString(text) {
			continue
		}
		out = append(out, rel)
	}
	sort.Strings(out)
	return out
}

func TestEveryHelmVenueAuthServiceStartIsListed(t *testing.T) {
	root := repoRoot(t)
	texts := map[string]string{}
	for _, path := range venueFiles(t, root) {
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if filepath.Dir(rel) != "ci" || !strings.HasSuffix(rel, ".sh") || strings.HasSuffix(rel, "_test.sh") {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		texts[rel] = string(raw)
	}
	for _, rel := range unlistedHelmVenues(texts) {
		t.Errorf("FAIL: %s installs the chart's auth-service from the chart and is not in helmVenueExempt: below phase 4 the chart renders no AUTH_USERS_OWNED, unset is false (CHAOS-13356)", rel)
	}
	// Non-vacuity: every listed venue is still found as a helm venue.
	for rel := range helmVenueExempt {
		if !helmVenueRe.MatchString(texts[rel]) {
			t.Errorf("FAIL: %s is listed as a helm venue but no longer installs auth-service from the chart: drop the row", rel)
		}
	}
	// Planted arms: an unlisted helm venue is caught, a listed one and a non-helm script are not.
	planted := map[string]string{
		"ci/new_auth_k3s.sh":   "helm install x --set authService.image.repository=r \\\n",
		"ci/check_auth_k8s.sh": "--set \"authService.image.repository=${I}\"\n",
		"ci/plain.sh":          "echo authService.image.repository=r is not a --set\n",
	}
	if got := unlistedHelmVenues(planted); len(got) != 1 || got[0] != "ci/new_auth_k3s.sh" {
		t.Errorf("FAIL: planted arm H1 (unlisted helm venue) found %v, want [ci/new_auth_k3s.sh]", got)
	}
}

func TestEveryVenueAuthServiceStartSetsUsersOwned(t *testing.T) {
	root := repoRoot(t)
	read := func(rel string) string {
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	stack, flags := read("ci/live_e2e_auth_stack.sh"), read("ci/live_e2e_auth_flags.tsv")
	composePath := filepath.Join(root, "compose.yml")
	service := asMap(asMap(parseYAML(t, read("compose.yml"), "compose.yml")["services"])["auth-service"])
	if !strings.Contains(asString(service["image"]), "DEV_HEALTH_GO_AUTH_SERVICE_IMAGE") {
		t.Fatal("FAIL: compose.yml has no auth-service service that runs the auth-service image")
	}
	env := mergedServiceEnv(readEnvCompose(t, composePath), nil)["auth-service"]
	if !composeUsersOwned(env) {
		t.Errorf("FAIL: compose.yml auth-service never sets AUTH_USERS_OWNED to true; unset is false, users not owned (CHAOS-13356)")
	}
	if !strings.Contains(stack, `with-env auth-service "${STATE}" -- "${STATE}/bin/auth-service"`) {
		t.Error("FAIL: ci/live_e2e_auth_stack.sh no longer starts auth-service through with-env auth-service: the start scan reads nothing")
	}
	if !authFlagsRowOwned(flags) {
		t.Errorf("FAIL: ci/live_e2e_auth_flags.tsv has no auth-service AUTH_USERS_OWNED true row: the live-e2e auth stack starts auth-service users not owned (CHAOS-13356)")
	}

	// Planted arms: each omission must be caught, by name.
	for _, m := range []struct {
		name string
		got  bool
	}{
		{"M1 compose auth-service without the switch", composeUsersOwned(withoutKey(env, "AUTH_USERS_OWNED"))},
		{"M2 compose auth-service switch false", composeUsersOwned(withKey(env, "AUTH_USERS_OWNED", "false"))},
		{"M3 flags row absent", authFlagsRowOwned(strings.ReplaceAll(flags, "auth-service\tAUTH_USERS_OWNED\ttrue", "auth-service\tAUTH_X\ttrue"))},
		{"M4 flags row false", authFlagsRowOwned(strings.ReplaceAll(flags, "auth-service\tAUTH_USERS_OWNED\ttrue", "auth-service\tAUTH_USERS_OWNED\tfalse"))},
	} {
		if m.got {
			t.Errorf("FAIL: planted arm %s passed the census", m.name)
		}
	}
}

func TestComposeUsersOwnedParsesLikeComposeAndTheRuntime(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		want        bool
	}{
		{"default without a colon is true", `${AUTH_USERS_OWNED-true}`, true},
		{"colon default is true", `${AUTH_USERS_OWNED:-true}`, true},
		{"literal quotes in the value are not true: the runtime rejects them", `'"true"'`, false},
		{"a default with a trailing space is owned: the runtime trims", `${AUTH_USERS_OWNED:-true }`, true},
		{"upper case TRUE is owned: the runtime lower-cases", `"TRUE"`, true},
	} {
		path := filepath.Join(t.TempDir(), "compose.yml")
		if err := os.WriteFile(path, []byte("services:\n  auth-service:\n    environment:\n      AUTH_USERS_OWNED: "+tc.value+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		env := mergedServiceEnv(readEnvCompose(t, path), nil)["auth-service"]
		if got := composeUsersOwned(env); got != tc.want {
			t.Errorf("%s: AUTH_USERS_OWNED: %s reads as owned=%v, want %v", tc.name, tc.value, got, tc.want)
		}
	}
}
