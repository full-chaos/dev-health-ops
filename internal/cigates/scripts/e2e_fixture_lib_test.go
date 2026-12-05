package scripts_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// ci/lib/e2e_fixture.sh is sourced by the live backend e2e and the metrics executed-proof runners. The tests below run
// its functions for real, with stub psql, dho and cigate executables (shell scripts; no Python anywhere).

func writeStub(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func stubbedSeedEnv(t *testing.T) (bin, state string) {
	t.Helper()
	bin = t.TempDir()
	state = filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(state, 0o755); err != nil {
		t.Fatal(err)
	}
	// psql answers the existing-user and existing-organization SELECTs from the state files, and swallows every other statement.
	writeStub(t, bin, "psql", `
case "$*" in
  *"SELECT 1 FROM organizations"*) [ -f "$STUB_STATE/org" ] && echo 1; exit 0 ;;
  *"SELECT id FROM users WHERE email"*) [ -f "$STUB_STATE/user" ] && cat "$STUB_STATE/user"; exit 0 ;;
  *"INSERT INTO users"*)
    echo "psql $*" >> "$STUB_STATE/psql.log"
    echo "bbbbbbbb-1111-4222-8333-444444444444" > "$STUB_STATE/user"
    echo "bbbbbbbb-1111-4222-8333-444444444444"
    exit 0 ;;
  *"INSERT INTO auth.sessions"*)
    echo "psql $*" >> "$STUB_STATE/psql.log"
    echo "cccccccc-1111-4222-8333-444444444444"
    exit 0 ;;
esac
echo "psql $*" >> "$STUB_STATE/psql.log"
exit 0
`)
	// dho refuses a second `orgs create --id` the way the verb does, refuses `users create` (auth-service owns users), and
	// logs every verb it runs.
	writeStub(t, bin, "dho", `
echo "dho $*" >> "$STUB_STATE/dho.log"
cat > /dev/null
case "$*" in
  *"orgs create"*)
    if [ -f "$STUB_STATE/org" ]; then echo "Error: Organization id already exists"; exit 1; fi
    touch "$STUB_STATE/org"
    echo "Created organization: E2E Org (slug: e2e-org, id: 11111111-2222-4333-8444-555555555555)"
    exit 0 ;;
  *"users create"*)
    echo "refused: This operation is served by the authentication service while it owns users" >&2
    exit 3 ;;
esac
echo "Updated user: e2e@test.local (id: bbbbbbbb-1111-4222-8333-444444444444)"
`)
	writeStub(t, bin, "cigate", `echo "token-for-$E2E_USER_ID-$E2E_SESSION_ID"`)
	return bin, state
}

func runSeed(t *testing.T, bin, state string) cmdResult {
	t.Helper()
	root := rootOf(t)
	script := `set -eu
source "` + filepath.Join(root, "ci/lib/e2e_fixture.sh") + `"
generate_auth_token
`
	env := append(inheritedEnv([]string{"PATH"}),
		"PATH="+bin+":"+withShims("/usr/bin:/bin"),
		"STUB_STATE="+state, "BIN_DIR="+bin,
		"POSTGRES_HOST=h", "POSTGRES_PORT=1", "POSTGRES_SUPERUSER=u", "POSTGRES_SUPERUSER_PASSWORD=p", "POSTGRES_DB=d",
		"POSTGRES_URI=postgresql+asyncpg://u:p@h:1/d", "E2E_ORG_ID=11111111-2222-4333-8444-555555555555",
		"E2E_ISSUER_URL=https://localhost:1", "E2E_ISSUER_KEY_FILE=/nonexistent")
	return cmdSpec{dir: root, env: env}.run("bash", "-c", script)
}

func TestSeedIdentityIsIdempotentAndWritesTheMembershipRaw(t *testing.T) {
	bin, state := stubbedSeedEnv(t)
	first := runSeed(t, bin, state)
	if first.code != 0 || strings.TrimSpace(first.stdout) != "token-for-bbbbbbbb-1111-4222-8333-444444444444-cccccccc-1111-4222-8333-444444444444" {
		t.Fatalf("first seed: rc=%d stdout=%q stderr=%q", first.code, first.stdout, tail(first.stderr, 400))
	}
	second := runSeed(t, bin, state)
	if second.code != 0 || strings.TrimSpace(second.stdout) != "token-for-bbbbbbbb-1111-4222-8333-444444444444-cccccccc-1111-4222-8333-444444444444" {
		t.Fatalf("a rerun against the same database must converge: rc=%d stdout=%q stderr=%q", second.code, second.stdout, tail(second.stderr, 400))
	}
	log, _ := os.ReadFile(filepath.Join(state, "dho.log"))
	if strings.Contains(string(log), "users create") {
		t.Errorf("the user is a raw write (auth-service owns users, the dho verb refuses); the verb ran:\n%s", log)
	}
	if strings.Contains(string(log), "users update") {
		t.Errorf("the membership is a raw write (the dho membership verbs go through auth-service, CHAOS-11799); the verb ran:\n%s", log)
	}
	psqlLog, _ := os.ReadFile(filepath.Join(state, "psql.log"))
	if strings.Contains(string(psqlLog), "INSERT INTO organizations") {
		t.Errorf("the user, the membership and the session rows may be raw writes, the organization may not:\n%s", psqlLog)
	}
	if n := strings.Count(string(psqlLog), "INSERT INTO users"); n != 1 {
		t.Errorf("the user row was written %d times, want 1 (the second run must reuse the existing user):\n%s", n, psqlLog)
	}
	if n := strings.Count(string(log), "orgs create --id 11111111-2222-4333-8444-555555555555 "); n != 1 {
		t.Errorf("orgs create --id ran %d times, want 1 (the second run must find the organization and skip the verb):\n%s", n, log)
	}
	if n := strings.Count(string(psqlLog), "INSERT INTO memberships"); n != 2 || !strings.Contains(string(psqlLog), "'bbbbbbbb-1111-4222-8333-444444444444', 'admin'") {
		t.Errorf("each seed must write the admin membership once (guarded, so a rerun converges), wrote %d:\n%s", n, psqlLog)
	}
	if n := strings.Count(string(psqlLog), "INSERT INTO auth.sessions"); n != 2 || !strings.Contains(string(psqlLog), "legacy_token_version") {
		t.Errorf("each seed must write one session pinned to the user's token_version, wrote %d:\n%s", n, psqlLog)
	}
}

var stampRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{6})?\+00:00$`)

func TestRunStartStampIsAUTCISO8601Stamp(t *testing.T) {
	root := rootOf(t)
	before := time.Now().UTC().Add(-time.Second)
	res := cmdSpec{dir: root, env: inheritedEnv(nil)}.run("bash", "-c", `set -eu
source "`+filepath.Join(root, "ci/lib/e2e_fixture.sh")+`"
run_start_stamp
`)
	if res.code != 0 {
		t.Fatalf("rc=%d stderr=%q", res.code, res.stderr)
	}
	stamp := strings.TrimSpace(res.stdout)
	if !stampRe.MatchString(stamp) {
		t.Fatalf("stamp %q is not a UTC ISO8601 stamp", stamp)
	}
	got, err := time.Parse("2006-01-02T15:04:05.999999999Z07:00", stamp)
	if err != nil {
		t.Fatal(err)
	}
	if got.Before(before) || got.After(time.Now().UTC().Add(time.Second)) {
		t.Errorf("stamp %s is not the current time", stamp)
	}
}

func TestRunnersTakeTheirRunStartFromTheStampFunction(t *testing.T) {
	for _, rel := range []string{"ci/run_live_backend_e2e.sh", "ci/run_metrics_executed_proof.sh"} {
		text := readText(t, scriptPath(t, rel))
		if !strings.Contains(text, `RUN_START="$(run_start_stamp)"`) {
			t.Errorf("%s must take RUN_START from run_start_stamp", rel)
		}
		if !strings.Contains(text, `source "${ROOT_DIR}/ci/lib/e2e_fixture.sh"`) {
			t.Errorf("%s must source ci/lib/e2e_fixture.sh", rel)
		}
	}
}

func TestRunStartStampGuardCatchesAMutatedStamp(t *testing.T) {
	root := rootOf(t)
	lib := mutatedCopy(t, filepath.Join(root, "ci/lib/e2e_fixture.sh"), `printf '%s\n' "${stamp}"`, `printf 'mutated\n'`)
	res := cmdSpec{dir: root, env: inheritedEnv(nil)}.run("bash", "-c", `set -eu
source "`+lib+`"
run_start_stamp
`)
	if stampRe.MatchString(strings.TrimSpace(res.stdout)) {
		t.Fatalf("a mutated stamp %q passed the stamp format check", res.stdout)
	}
}
