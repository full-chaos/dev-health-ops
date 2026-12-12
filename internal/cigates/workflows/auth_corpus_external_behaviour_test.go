package workflows_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// Behaviour of ci/auth_corpus_external.sh and ci/auth_corpus_set_env.sh against a fake docker: it records every
// call, answers the few queries the scripts make, and blocks on `up` when asked. No docker runs.

// fakeSigningPEM is what the fake docker's `cp` of auth-service's signing key writes: a marker no output may show.
const fakeSigningPEM = "FAKE-SIGNING-KEY-MARKER-7f3e9c21"

type fakeDocker struct {
	dir, record string
}

func newFakeDocker(t *testing.T) fakeDocker {
	t.Helper()
	dir := t.TempDir()
	record := filepath.Join(dir, "calls")
	docker := `#!/bin/sh
printf '%s\n' "$*" >> "` + record + `"
case "$*" in
  *" cp auth-service:"*)
    # docker compose cp writes the key file itself, with the container file's mode.
    for arg in "$@"; do last="$arg"; done
    printf '%s\n' "$FAKE_SIGNING_PEM" > "$last" && chmod 0400 "$last" ;;
  *users-backfill*)
    if [ -n "$FAKE_FAIL_BACKFILL" ]; then exit 1; fi ;;
  *" down "*)
    if [ -n "$FAKE_BLOCK_DOWN" ]; then exec sleep "$FAKE_BLOCK_DOWN"; fi ;;
  *" up "*)
    case "$*" in
      *--force-recreate*" auth-service") : > "` + record + `.owned" ;;
      *--force-recreate*" go-api") printf '%s %s\n' "${AUTH_PROXY_CREDENTIALS:-}" "${AUTH_USERS_OWNED:-}" >> "` + record + `.goapi" ;;
    esac
    case "$*" in
      *" go-api")
        flags="sessions=${AUTH_PROXY_SESSIONS:-} local_login=${AUTH_PROXY_LOCAL_LOGIN:-} credentials=${AUTH_PROXY_CREDENTIALS:-} social=${AUTH_PROXY_SOCIAL:-} oidc=${AUTH_PROXY_OIDC:-} saml=${AUTH_PROXY_SAML:-} oauth=${AUTH_PROXY_OAUTH:-}"
        printf '%s\n' "$flags" >> "` + record + `.goapiup"
        # Leg acp (its state names AUTH_PROXY_URL): go-api runs users owned (compose.yml's default) and refuses to start
        # without sessions, local login and credentials forwarded (apiservice/usersowned.go).
        if [ -n "${AUTH_PROXY_URL:-}" ]; then
          case "$flags" in
            "sessions=true local_login=true credentials=true "*) ;;
            *) echo "go-api: AUTH_USERS_OWNED needs AUTH_PROXY_SESSIONS, AUTH_PROXY_LOCAL_LOGIN and AUTH_PROXY_CREDENTIALS" >&2; exit 1 ;;
          esac
        fi ;;
    esac
    printf '%s %s\n' "${AUTH_SESSION_SUCCESSOR_KEY:-}" "${AUTH_LOGIN_LOCKOUT_KEY:-}" >> "` + record + `.keys"
    for arg in "$@"; do last="$arg"; done
    printf '%s bootstrap=%s subject=%s credential=%s token=%s\n' "$last" "${AUTH_WORKLOAD_BOOTSTRAP:-}" "${AUTH_SESSION_ISSUE_WORKLOAD_SUBJECT:-}" "${AUTH_SESSION_ISSUE_CREDENTIAL:-}" "${AUTH_SESSION_ISSUE_TOKEN:+set}" >> "` + record + `.workload"
    printf '%s %s\n' "$last" "${AUTH_TOKEN_ISSUER_URL:-unset}" >> "` + record + `.upissuer"
    if [ -n "$FAKE_BLOCK_UP" ]; then exec sleep "$FAKE_BLOCK_UP"; fi
    if [ -n "$FAKE_FAIL_UP" ]; then exit 1; fi ;;
  *" logs "*" auth-service"*)
    if [ -z "${FAKE_AUTH_LOGS+x}" ]; then echo 'level=INFO msg="listener bound"'; else printf '%s\n' "$FAKE_AUTH_LOGS"; fi ;;
  *" port "*) echo 127.0.0.1:12345 ;;
  *" config --format json"*)
    if [ -n "${FAKE_COMPOSE_CONFIG:-}" ]; then printf '%s\n' "$FAKE_COMPOSE_CONFIG"; else echo '{"services":{"go-api":{"environment":{"AUTH_PROXY_SESSIONS":"true","AUTH_PROXY_LOCAL_LOGIN":"true","AUTH_PROXY_CREDENTIALS":"true","AUTH_PROXY_SOCIAL":"true","AUTH_USERS_OWNED":"true"}},"auth-service":{"environment":{"AUTH_TOKEN_ISSUER_URL":"https://auth.corpus.example","AUTH_SIGNING_KEY_ID":"auth-signing-corpus"}}}}'; fi ;;
  *" ps -q go-api"*) echo cid-go-api ;;
  *"exec -T postgres psql"*"-At -f -"*) echo prn_AAAAAAAAAAAAAAAAAAAAAA ;;
  *"inspect --format"*)
    # go-api refuses AUTH_USERS_OWNED=true without AUTH_PROXY_CREDENTIALS (apiservice/usersowned.go)
    if [ -z "$FAKE_HEALTH" ] && [ -e "` + record + `.goapi" ] && [ "$(tail -n 1 "` + record + `.goapi")" = " true" ]; then echo unhealthy; else echo "${FAKE_HEALTH:-healthy}"; fi ;;
esac
exit 0
`
	goShim := "#!/bin/sh\n" + realGoPassThrough(t) + `case "$*" in
  *" certs -out "*)
    for arg in "$@"; do last="$arg"; done
    mkdir -p "$last" && : > "$last/ca.pem" && : > "$last/server.pem" && : > "$last/server.key" ;;
esac
case "$1" in
  test)
    case "$*" in
      *" -c "*)
        # go test -c ... -o BIN: BIN is the fake test binary, its pid is recorded where the test can read it.
        for arg in "$@"; do if [ "$prev" = "-o" ]; then out="$arg"; fi; prev="$arg"; done
        printf '%s\n' "$*" >> "` + record + `.compile"
        cat > "$out" <<'BIN'
#!/bin/sh
printf 'SMTPADMIN %s\n' "$DEVHEALTH_AUTH_ORACLE_SMTP_ADMIN" >> "$FAKE_RECORD"
printf 'TESTENV forwarded=%s owned=%s\n' "${DEVHEALTH_AUTH_ORACLE_FORWARDED-unset}" "${DEVHEALTH_AUTH_ORACLE_USERS_OWNED-unset}" >> "$FAKE_RECORD"
printf '%s\n' "${DEVHEALTH_AUTH_ORACLE_FORWARDED-unset}" >> "$FAKE_RECORD.forwarded"
printf '%s\n' "${DEVHEALTH_AUTH_ORACLE_SESSION_ISSUER-unset}" >> "$FAKE_RECORD.issuer"
printf '%s\n' "${DEVHEALTH_AUTH_ORACLE_USERS_OWNED-unset}" >> "$FAKE_RECORD.usersowned"
key="${DEVHEALTH_AUTH_ORACLE_SIGNING_KEY_FILE-unset}"
printf '%s %s %s %s\n' "$key" "${DEVHEALTH_AUTH_ORACLE_SIGNING_KEY_ID-unset}" "$(stat -c %a "$key" 2>/dev/null)" "$(stat -c %a "$(dirname "$key")" 2>/dev/null)" >> "$FAKE_RECORD.signing"
if [ -f "$key" ]; then cat "$key" >> "$FAKE_RECORD.signingcontent"; fi
if [ -n "$FAKE_GO_TEST_EXITS" ]; then exit 0; fi
[ -n "${DEVHEALTH_AUTH_ORACLE_SEEDED_FILE:-}" ] || { echo "fake corpus test: DEVHEALTH_AUTH_ORACLE_SEEDED_FILE is empty" >&2; exit 1; }
[ -n "${DEVHEALTH_AUTH_ORACLE_FLIPPED_FILE:-}" ] || { echo "fake corpus test: DEVHEALTH_AUTH_ORACLE_FLIPPED_FILE is empty" >&2; exit 1; }
printf '%s\n' "$$" > "$FAKE_TEST_PID_FILE"
printf 'SEEDED\n' >> "$FAKE_RECORD"
: > "$DEVHEALTH_AUTH_ORACLE_SEEDED_FILE"
# command -p sleep (the default PATH), not the PATH sleep: the retry cells put a no-op sleep first on PATH, which made
# this bound a call count.
tries="${FAKE_FLIP_TRIES:-300}"
i=0
while [ ! -e "$DEVHEALTH_AUTH_ORACLE_FLIPPED_FILE" ] && [ "$i" -lt "$tries" ]; do command -p sleep 0.1; i=$((i+1)); done
[ -e "$DEVHEALTH_AUTH_ORACLE_FLIPPED_FILE" ] || { echo "fake corpus test: no flipped file after $tries tries of 0.1 s: $DEVHEALTH_AUTH_ORACLE_FLIPPED_FILE" >&2; exit 1; }
printf 'FLIPPED %s\n' "$(cat "$DEVHEALTH_AUTH_ORACLE_FLIPPED_FILE")" >> "$FAKE_RECORD"
BIN
        chmod 0755 "$out" ;;
    esac ;;
esac
exit 0
`
	chmodShim := `#!/bin/sh
if [ "$1" = 0600 ]; then
  [ "${2:-}" != -- ] || shift
  [ -n "${2:-}" ] || { echo "fake chmod: no path after mode 0600" >&2; exit 1; }
  stat -c %a -- "$2" >> "` + record + `.premode" || { echo "fake chmod: cannot read the mode of $2" >&2; exit 1; }
  exec /bin/chmod 0600 "$2"
fi
exec /bin/chmod "$@"
`
	for name, body := range map[string]string{"docker": docker, "go": goShim, "chmod": chmodShim} {
		if err := writeExecFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return fakeDocker{dir: dir, record: record}
}

func (f fakeDocker) calls(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(f.record)
	if err != nil {
		return ""
	}
	return string(raw)
}

func (f fakeDocker) env(extra ...string) []string {
	return append([]string{"PATH=" + f.dir + ":" + os.Getenv("PATH"), "HOME=" + f.dir,
		"FAKE_RECORD=" + f.record, "FAKE_TEST_PID_FILE=" + f.record + ".testpid", "FAKE_SIGNING_PEM=" + fakeSigningPEM}, extra...)
}

func TestAuthCorpusExternalCleansUpWhenTerminated(t *testing.T) {
	fake := newFakeDocker(t)
	cmd := exec.Command("bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
	cmd.Env = fake.env("FAKE_BLOCK_UP=3")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	deadline := time.Now().Add(20 * time.Second)
	for !strings.Contains(fake.calls(t), " up ") {
		if time.Now().After(deadline) {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			t.Fatalf("the script never reached `compose up`: %q", fake.calls(t))
		}
		time.Sleep(100 * time.Millisecond)
	}
	// The script itself is terminated (a wrapper such as timeout signals only its child) while compose is still
	// running: bash then dies at once unless it traps the signal, and an EXIT trap alone does not run.
	if err := syscall.Kill(cmd.Process.Pid, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		t.Fatal("the script did not exit after SIGTERM and the end of compose")
	}
	if !strings.Contains(fake.calls(t), " down --volumes") {
		t.Errorf("SIGTERM left the compose project behind; calls:\n%s", fake.calls(t))
	}
}

func setEnvFixture(t *testing.T, fake fakeDocker) (state string, env []string) {
	t.Helper()
	state = filepath.Join(t.TempDir(), "state.env")
	if err := os.WriteFile(state, []byte("export LINK_TOKEN_SECRET=key\nexport AUTH_AUTO_CREATE_ORG_ON_REGISTER=old\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return state, fake.env("AUTH_CORPUS_PROJECT=authcorpus1a2b3c", "AUTH_CORPUS_STATE="+state)
}

func TestAuthCorpusSetEnvRecreatesGoAPIAndKeepsTheState(t *testing.T) {
	fake := newFakeDocker(t)
	state, env := setEnvFixture(t, fake)
	if out, code := runSetEnv(t, env, "AUTH_AUTO_CREATE_ORG_ON_REGISTER", " OFF "); code != 0 {
		t.Fatalf("set: exit %d: %s", code, out)
	}
	calls := fake.calls(t)
	if !strings.Contains(calls, "compose -p authcorpus1a2b3c") || !strings.Contains(calls, "up --detach --no-deps --force-recreate --no-build go-api") {
		t.Errorf("go-api was not recreated through compose; calls:\n%s", calls)
	}
	raw, _ := os.ReadFile(state)
	text := string(raw)
	if !strings.Contains(text, "export LINK_TOKEN_SECRET=key") || strings.Contains(text, "=old") || !strings.Contains(text, "AUTH_AUTO_CREATE_ORG_ON_REGISTER=") {
		t.Errorf("state after the set:\n%s", text)
	}
	if out, code := runSetEnv(t, env, "AUTH_AUTO_CREATE_ORG_ON_REGISTER", ""); code != 0 {
		t.Fatalf("unset: exit %d: %s", code, out)
	}
	raw, _ = os.ReadFile(state)
	if strings.Contains(string(raw), "AUTH_AUTO_CREATE_ORG_ON_REGISTER") || !strings.Contains(string(raw), "LINK_TOKEN_SECRET") {
		t.Errorf("state after the unset:\n%s", raw)
	}
}

func TestAuthCorpusSetEnvGivesUpWhenGoAPIStaysUnhealthy(t *testing.T) {
	t.Parallel()
	fake := newFakeDocker(t)
	_, env := setEnvFixture(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_set_env.sh"), "X_NAME", "v")
	cmd.Env = append(env, "FAKE_HEALTH=starting", "AUTH_CORPUS_WAIT_SECONDS=3")
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("the wait is not bounded by AUTH_CORPUS_WAIT_SECONDS: still running after 15 s; output:\n%s", out)
	}
	if err == nil || !strings.Contains(string(out), "healthy") {
		t.Errorf("an unhealthy go-api was reported as ready: err=%v output=%s", err, out)
	}
}

func TestAuthCorpusExternalCleanupIsBounded(t *testing.T) {
	t.Parallel()
	fake := newFakeDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
	cmd.Env = fake.env("FAKE_FAIL_UP=1", "FAKE_BLOCK_DOWN=40", "AUTH_CORPUS_DOWN_SECONDS=2")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("a hung `compose down` held the cleanup past AUTH_CORPUS_DOWN_SECONDS (still running after 12 s); output:\n%s", out)
	}
	if err == nil {
		t.Errorf("the script reported success although compose up failed:\n%s", out)
	}
}

// CHAOS-13356: leg acp runs users owned from bring-up, and go-api refuses users owned unless sessions, local login and
// credentials are forwarded. So leg acp starts auth-service first (compose orders migrate before auth-migrate), twice
// (step 1, then step 1b with the workload subject), and go-api once, in step 1e, after the probe and the sessions grants;
// the only later up is the auth-service recreate of the seeded users' copy.
func TestAuthCorpusExternalAcpLegStartsGoAPIOnlyAfterAuthServiceServes(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
		t.Fatalf("want a pass, got err=%v:\n%s", err, out)
	}
	var ups []string
	grants, goAPI := -1, -1
	for i, call := range strings.Split(fake.calls(t), "\n") {
		if strings.Contains(call, "run --rm --no-deps -e AUTH_PROXY_SESSIONS=true go-river-migrate") && grants < 0 {
			grants = i
		}
		if strings.Contains(call, " up ") {
			ups = append(ups, call[strings.Index(call, " up ")+4:])
			if strings.HasSuffix(call, " go-api") && goAPI < 0 {
				goAPI = i
			}
		}
	}
	want := []string{" auth-service", " auth-service", " go-api", " auth-service"}
	if len(ups) != len(want) {
		t.Fatalf("want %d `compose up` calls (auth-service, auth-service, go-api, the seed copy's auth-service), got %d: %q", len(want), len(ups), ups)
	}
	for i, svc := range want {
		if !strings.HasSuffix(ups[i], svc) {
			t.Errorf("up %d = %q, want it to end with %q", i, ups[i], svc)
		}
	}
	if !strings.Contains(ups[0], "--build") || strings.Contains(ups[0], "--no-deps") {
		t.Errorf("step 1 must start auth-service with its dependencies (the migrations): %q", ups[0])
	}
	if !strings.Contains(ups[3], "--force-recreate") {
		t.Errorf("the last up must be the seed copy's auth-service recreate: %q", ups[3])
	}
	if grants < 0 || goAPI < grants {
		t.Errorf("want the sessions grants (call %d) before go-api's first start (call %d)", grants, goAPI)
	}
	if strings.Index(out, "leg acp forwards: ") > strings.Index(out, "step 1e: ") {
		t.Errorf("go-api must start only after the probe:\n%s", out)
	}
}

// `compose up --wait-timeout` bounds the wait for health, not a build or a hung compose command: every up carries
// its own bound.
func TestAuthCorpusExternalUpIsBounded(t *testing.T) {
	t.Parallel()
	fake := newFakeDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
	cmd.Env = fake.env("FAKE_BLOCK_UP=60", "AUTH_CORPUS_UP_SECONDS=2", "AUTH_CORPUS_DOWN_SECONDS=2")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("a hung `compose up` was not bounded by AUTH_CORPUS_UP_SECONDS (still running after 12 s); output:\n%s", out)
	}
	if err == nil {
		t.Errorf("the script reported success although compose up never finished:\n%s", out)
	}
}

func TestAuthCorpusSetEnvRecreateIsBounded(t *testing.T) {
	t.Parallel()
	fake := newFakeDocker(t)
	_, env := setEnvFixture(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_set_env.sh"), "X_NAME", "v")
	cmd.Env = append(env, "FAKE_BLOCK_UP=60", "AUTH_CORPUS_WAIT_SECONDS=2")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("a hung recreate was not bounded (still running after 12 s); output:\n%s", out)
	}
	if err == nil {
		t.Errorf("the hook reported success although the recreate never finished:\n%s", out)
	}
}

// fakeCurl answers the acp leg's two kinds of curl call: OPTIONS to auth-service's API port prints 405 for a path in
// FAKE_SERVED (comma-separated paths) and 404 for any other; the /metrics read prints FAKE_METRICS.
func (f fakeDocker) withCurl(t *testing.T) {
	t.Helper()
	curl := `#!/bin/bash
for arg in "$@"; do last="$arg"; done
if [[ " $* " == *"/mails"* ]] && [ -n "${FAKE_SINK_DOWN:-}" ]; then exit 22; fi
if [[ " $* " == *" -X OPTIONS "* ]]; then
  path="/${last#http://*/}"
  served="${FAKE_SERVED}"
  if [[ ",${served}," == *",${path},"* ]]; then printf 405; else printf 404; fi
  exit 0
fi
printf '%s\n' "${FAKE_METRICS:-}"
`
	if err := writeExecFile(filepath.Join(f.dir, "curl"), []byte(curl), 0o755); err != nil {
		t.Fatal(err)
	}
}

// runAcpLeg runs leg acp as the script does: users owned by auth-service from bring-up.
func runAcpLeg(t *testing.T, extra ...string) (fakeDocker, string, error) {
	t.Helper()
	return runAcpLegWith(t, extra...)
}

func runAcpLegWith(t *testing.T, extra ...string) (fakeDocker, string, error) {
	t.Helper()
	fake := newFakeDocker(t)
	fake.withCurl(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "acp")
	cmd.Env = fake.env(extra...)
	out, err := cmd.CombinedOutput()
	return fake, string(out), err
}

// goAPIUps returns, per `compose up` of go-api, the AUTH_PROXY_* flags its environment carried (the fake docker's record).
func goAPIUps(t *testing.T, fake fakeDocker) []string {
	t.Helper()
	raw, err := os.ReadFile(fake.record + ".goapiup")
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
}

// goAPIRecreates counts go-api's recreates (ci/auth_corpus_set_env.sh): leg acp sets its flags before go-api first starts.
func goAPIRecreates(calls string) int {
	n := 0
	for _, line := range strings.Split(calls, "\n") {
		if strings.Contains(line, " up ") && strings.Contains(line, "--force-recreate") && strings.HasSuffix(line, " go-api") {
			n++
		}
	}
	return n
}

// ownedFlags is the fake docker's record of a go-api start that forwards production's set (users owned).
const ownedFlags = "sessions=true local_login=true credentials=true social=true oidc= saml= oauth="

// Leg acp forwards an aggregate only when the running auth-service serves every route of it, and the sessions
// aggregate gates the others: a flag on for a route auth-service does not serve would compare auth-service's 404
// with go-api's answer. CHAOS-13356: auth-service owns users from bring-up, so credentials and social must be served
// too, and go-api starts once, with the flags of the forwarded set. The OAuth authorize pair is probed but kept on
// go-api (AUTH_PROXY_OAUTH stays off, as in production), served or not.
func TestAuthCorpusAcpLegForwardsOnlyWhatAuthServiceServes(t *testing.T) {
	t.Parallel()
	sessions := "/api/v1/auth/refresh,/api/v1/auth/logout,/api/v1/auth/validate,/api/v1/auth/switch-org"
	forwarded := func(aggregate string) string {
		return `devhealth_api_auth_proxy_requests_total{aggregate="` + aggregate + `",outcome="forwarded"} 3`
	}
	for name, tc := range map[string]struct {
		served, metrics string
		wantGoAPI       string
		wantForwards    string
		wantProbes      []string
		wantError       string
	}{
		"nothing served": {wantError: "required aggregate sessions is not served by auth-service", wantProbes: []string{
			"probe sessions: not served (4 routes)", "probe local_login: not served (1 routes)", "probe credentials: not served (6 routes)",
			"probe social: not served (1 routes)", "probe oidc: not served (5 routes)", "probe saml: not served (3 routes)",
			"probe oauth: not served (2 routes)"}},
		"login without sessions": {served: "/api/v1/auth/login", wantError: "required aggregate sessions is not served by auth-service",
			wantProbes: []string{"probe sessions: not served (4 routes)", "probe local_login: served (1 routes)"}},
		"sessions only": {served: sessions, wantError: "required aggregate local_login is not served by auth-service"},
		"sessions and login, credentials not served": {served: sessions + ",/api/v1/auth/login",
			wantError: "aggregate credentials is not served by auth-service, which owns the users"},
		"social not served": {served: sessions + ",/api/v1/auth/login," + credentialsRoutes,
			wantError: "aggregate social is not served by auth-service, which owns the users"},
		"the owned set": {served: ownedServed, metrics: ownedMetrics, wantGoAPI: ownedFlags,
			wantForwards: "leg acp forwards: sessions local_login credentials social\n"},
		"the owned set and oidc": {served: ownedServed + "," + oidcServed,
			metrics: ownedMetrics + "\n" + forwarded("oidc"), wantGoAPI: "sessions=true local_login=true credentials=true social=true oidc=true saml= oauth=",
			wantForwards: "leg acp forwards: sessions local_login credentials social oidc\n"},
		"OAuth served by auth-service, kept on go-api": {served: ownedServed + ",/oauth/authorize", metrics: ownedMetrics, wantGoAPI: ownedFlags,
			wantForwards: "leg acp forwards: sessions local_login credentials social\n", wantProbes: []string{"probe oauth: served (2 routes)"}},
		"OAuth forwarded while kept on go-api": {served: ownedServed + ",/oauth/authorize", wantGoAPI: ownedFlags,
			metrics: ownedMetrics + "\n" + forwarded("oauth"), wantError: "go-api forwarded aggregate oauth, whose flag is off"},
		"half an aggregate": {served: "/api/v1/auth/refresh", wantError: "auth-service serves 1 of the 4 routes of aggregate sessions",
			wantProbes: []string{"probe sessions: partial (1 of 4 routes served)"}},
		"half a non-session aggregate": {served: sessions + ",/api/v1/auth/oidc/p-probe/authorize",
			wantError:  "auth-service serves 1 of the 5 routes of aggregate oidc",
			wantProbes: []string{"probe sessions: served (4 routes)", "probe oidc: partial (1 of 5 routes served)"}},
		// The OAuth pair rides the oidc aggregate (internal/apiservice authproxy.go oauthPairProxyRoutes): the OIDC routes
		// alone, without the OAuth pair, are a partial mount.
		"oidc without the OAuth pair": {served: ownedServed + ",/api/v1/auth/oidc/p-probe/authorize,/api/v1/auth/oidc/p-probe/callback",
			wantError:  "auth-service serves 2 of the 5 routes of aggregate oidc",
			wantProbes: []string{"probe oidc: partial (2 of 5 routes served)"}},
		"half a non-session aggregate without sessions": {served: "/api/v1/auth/saml/p-probe/metadata",
			wantError: "auth-service serves 1 of the 3 routes of aggregate saml"},
		"served but not forwarded": {served: ownedServed, wantGoAPI: ownedFlags, wantError: "no forwarded request for aggregate sessions"},
		"forwarded while off": {served: ownedServed, wantGoAPI: ownedFlags, metrics: ownedMetrics + "\n" + forwarded("saml"),
			wantError: "go-api forwarded aggregate saml, whose flag is off"},
	} {
		t.Run(name, func(t *testing.T) {
			fake, out, err := runAcpLeg(t, "FAKE_SERVED="+tc.served, "FAKE_METRICS="+tc.metrics)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(out, tc.wantError) {
					t.Fatalf("want a failure naming %q, got err=%v:\n%s", tc.wantError, err, out)
				}
			} else if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
				t.Fatalf("want a pass, got err=%v:\n%s", err, out)
			}
			if tc.wantForwards != "" && !strings.Contains(out, tc.wantForwards) {
				t.Errorf("want %q in the output:\n%s", tc.wantForwards, out)
			}
			for _, line := range tc.wantProbes {
				if !strings.Contains(out, line+"\n") {
					t.Errorf("want the probe line %q in the output:\n%s", line, out)
				}
			}
			ups := goAPIUps(t, fake)
			if tc.wantGoAPI == "" {
				if len(ups) != 0 {
					t.Errorf("go-api started although the probe failed: %q", ups)
				}
			} else if len(ups) != 1 || ups[0] != tc.wantGoAPI {
				t.Errorf("go-api starts = %q, want exactly one with %q", ups, tc.wantGoAPI)
			}
			if n := goAPIRecreates(fake.calls(t)); n != 0 {
				t.Errorf("go-api was recreated %d times for its flags, want none: they are set before it starts", n)
			}
		})
	}
}

// Leg acp signs go-api in with its workload token, never a svc_authsess_ credential: the bootstrap credential is written
// and the api principal read before auth-service starts, auth-service starts with the bootstrap exchange and that
// subject, the sessions-owned grants run before go-api first restarts with the sessions flag, and that restart selects
// the workload credential with no AUTH_SESSION_ISSUE_TOKEN in its environment.
func TestAuthCorpusAcpLegSignsInWithTheWorkloadTokenAndGrantsBeforeTheSessionsFlag(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil {
		t.Fatalf("leg acp failed: %v\n%s", err, out)
	}
	calls := fake.calls(t)
	if strings.Contains(calls, "svc_authsess_") || strings.Contains(out, "svc_authsess_") {
		t.Fatalf("a session issue token reached a docker argument or the output:\n%s\n%s", calls, out)
	}
	lines := strings.Split(calls, "\n")
	index := func(match func(string) bool) int {
		for i, line := range lines {
			if match(line) {
				return i
			}
		}
		return -1
	}
	has := func(part string) func(string) bool {
		return func(line string) bool { return strings.Contains(line, part) }
	}
	bootstrap := index(has("run --build --rm auth-workload-bootstrap"))
	subject := index(has("exec -T postgres psql"))
	authUp := -1
	if subject >= 0 {
		for i, line := range lines[subject:] {
			if strings.Contains(line, " up ") && strings.HasSuffix(line, " auth-service") {
				authUp = subject + i
				break
			}
		}
	}
	grants := index(has("run --rm --no-deps -e AUTH_PROXY_SESSIONS=true go-river-migrate"))
	goAPI := index(func(line string) bool {
		return strings.Contains(line, " up ") && strings.HasSuffix(line, " go-api")
	})
	if bootstrap < 0 || subject < 0 || authUp < 0 || !(bootstrap < subject && subject < authUp) {
		t.Fatalf("want the bootstrap run (%d), then the subject read (%d), then auth-service up (%d):\n%s", bootstrap, subject, authUp, calls)
	}
	if grants < 0 || goAPI < 0 || !(grants < goAPI) {
		t.Fatalf("want the grants (%d) before go-api's first start (%d):\n%s", grants, goAPI, calls)
	}
	raw, err := os.ReadFile(fake.record + ".workload")
	if err != nil {
		t.Fatal(err)
	}
	const subjectEnv = "subject=prn_AAAAAAAAAAAAAAAAAAAAAA"
	var authService, goAPISessions bool
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.Contains(line, "token=set") {
			t.Errorf("a compose up carried AUTH_SESSION_ISSUE_TOKEN: %q", line)
		}
		switch {
		case strings.HasPrefix(line, "auth-service "):
			authService = authService || (strings.Contains(line, "bootstrap=true") && strings.Contains(line, subjectEnv))
		case strings.HasPrefix(line, "go-api "):
			goAPISessions = goAPISessions || strings.Contains(line, "credential=workload")
		}
	}
	if !authService {
		t.Errorf("auth-service never started with AUTH_WORKLOAD_BOOTSTRAP=true and the api subject:\n%s", raw)
	}
	if !goAPISessions {
		t.Errorf("go-api never started with AUTH_SESSION_ISSUE_CREDENTIAL=workload:\n%s", raw)
	}
}

// CHAOS-13126: go-api verifies the venue's EdDSA tokens with its issuer's key set (authverify's JWKS client dials
// <issuer>/.well-known/openid-configuration and jwks.json), so leg acp starts go-api and auth-service with the issuer
// compose's auth-issuer serves (compose.yml's AUTH_TOKEN_ISSUER_URL default), not the workload lib's default, which
// no host serves: there every venue token answered 503.
func TestAuthCorpusAcpLegUsesTheIssuerAuthIssuerServes(t *testing.T) {
	t.Parallel()
	compose, err := os.ReadFile(filepath.Join(authProofRoot(t), "compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	served := regexp.MustCompile(`AUTH_ACCESS_TOKEN_ISSUER: \$\{AUTH_TOKEN_ISSUER_URL:-(https://[^}]+)\}`).FindSubmatch(compose)
	if served == nil {
		t.Fatal("compose.yml names no AUTH_TOKEN_ISSUER_URL default for go-api's AUTH_ACCESS_TOKEN_ISSUER")
	}
	issuer := string(served[1])
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil {
		t.Fatalf("leg acp failed: %v\n%s", err, out)
	}
	raw, err := os.ReadFile(fake.record + ".upissuer")
	if err != nil {
		t.Fatal(err)
	}
	ups := map[string]int{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		service, got, _ := strings.Cut(line, " ")
		if service != "go-api" && service != "auth-service" {
			continue
		}
		ups[service]++
		if got != issuer {
			t.Errorf("%s started with AUTH_TOKEN_ISSUER_URL=%q, want the issuer auth-issuer serves %q", service, got, issuer)
		}
	}
	if ups["go-api"] == 0 || ups["auth-service"] == 0 {
		t.Fatalf("want go-api and auth-service started at least once each, got %v:\n%s", ups, raw)
	}
}

func metric(aggregate string) string {
	return `devhealth_api_auth_proxy_requests_total{aggregate="` + aggregate + `",outcome="forwarded"} 3`
}

// upKeys returns, per `compose up`, the successor key and the lockout key in the environment the script gave compose.
func upKeys(t *testing.T, fake fakeDocker) [][2]string {
	t.Helper()
	raw, err := os.ReadFile(fake.record + ".keys")
	if err != nil {
		t.Fatal(err)
	}
	var out [][2]string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var row [2]string
		copy(row[:], strings.Fields(line))
		out = append(out, row)
	}
	return out
}

const requiredServed = "/api/v1/auth/refresh,/api/v1/auth/logout,/api/v1/auth/validate,/api/v1/auth/switch-org,/api/v1/auth/login,/api/v1/auth/social-login"

// ownedServed is what auth-service serves with users owned and the session keys set: the required aggregates, social
// and credentials (CHAOS-13356: every run of leg acp). ownedMetrics is go-api forwarding all four.
const ownedServed = requiredServed + "," + credentialsRoutes

// oidcServed is every path of the oidc aggregate (ci/auth_corpus_acp_routes.tsv): the 2 OIDC routes and the OAuth
// pair, whose POST and GET authorize share one path.
const oidcServed = "/api/v1/auth/oidc/p-probe/authorize,/api/v1/auth/oidc/p-probe/callback," +
	"/api/v1/auth/oauth/p-probe/authorize,/api/v1/auth/oauth/p-probe/callback"

var ownedMetrics = metric("sessions") + "\n" + metric("local_login") + "\n" + metric("credentials") + "\n" + metric("social")

// Leg acp gives auth-service freshly made session keys through the compose environment only: never an argument, never
// the output (CI masks them first), and none at all when AUTH_CORPUS_OMIT_AUTH_KEYS is set.
func TestAuthCorpusAcpLegKeysStayOutOfArgumentsAndOutput(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil {
		t.Fatalf("leg acp failed: %v\n%s", err, out)
	}
	rows := upKeys(t, fake)
	if len(rows) == 0 {
		t.Fatal("no compose up recorded")
	}
	calls := fake.calls(t)
	for _, row := range rows {
		if len(row[0]) != 43 || len(row[1]) != 43 || row[0] == row[1] {
			t.Fatalf("a compose up did not get two distinct 43-character keys: %v", row)
		}
		for _, key := range row {
			if strings.Contains(out, key) || strings.Contains(calls, key) {
				t.Fatalf("a session key reached a docker argument or the output:\n%s\n%s", calls, out)
			}
		}
	}
}

func TestAuthCorpusAcpLegMasksTheKeysBeforeAnythingElse(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "GITHUB_ACTIONS=true", "CHECK_GO_JOB_CAP_MIN=30", "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil {
		t.Fatalf("leg acp failed: %v\n%s", err, out)
	}
	row := upKeys(t, fake)[0]
	for _, key := range row {
		if got := strings.Count(out, key); got != 1 || !strings.Contains(out, "::add-mask::"+key+"\n") {
			t.Errorf("a key appears %d times in the output, want once as the mask command:\n%s", got, out)
		}
		if strings.Index(out, "::add-mask::"+key) > strings.Index(out, "step 1:") {
			t.Error("a key is masked after the first step started")
		}
	}
}

func TestAuthCorpusAcpLegOmitsEveryKeyWhenAsked(t *testing.T) {
	fake, out, err := runAcpLeg(t, "AUTH_CORPUS_OMIT_AUTH_KEYS=1", "FAKE_SERVED=")
	if err == nil || !strings.Contains(out, "required aggregate sessions is not served by auth-service") {
		t.Fatalf("want a failure on the required aggregate sessions, got err=%v:\n%s", err, out)
	}
	for _, row := range upKeys(t, fake) {
		if row != ([2]string{}) {
			t.Fatalf("a compose up got a key although they were omitted: %v", row)
		}
	}
}

// The state file holds the session keys: it is created under umask 077, so it is 0600 from its first write, even
// when the caller's umask would make it world-readable.
func TestAuthCorpusStateFileIsPrivateFromItsFirstWrite(t *testing.T) {
	fake := newFakeDocker(t)
	fake.withCurl(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", `umask 000; exec bash "$1" acp`, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"))
	cmd.Env = fake.env("FAKE_SERVED=")
	_, _ = cmd.CombinedOutput()
	raw, err := os.ReadFile(fake.record + ".premode")
	if err != nil {
		t.Fatalf("the script never made the state file private: %v", err)
	}
	if got := strings.TrimSpace(string(raw)); got != "600" {
		t.Errorf("the state file mode before its chmod is %q, want 600", got)
	}
}

// A failed run dumps the logs of auth-service (a whole corpus run: it is the side whose answers are compared with
// go-api's) and of the provider stub, next to go-api's own.
func TestAuthCorpusFailureDumpIncludesAuthServiceAndTheStub(t *testing.T) {
	fake, out, err := runAcpLeg(t, "FAKE_SERVED=")
	if err == nil {
		t.Fatalf("want a failing run:\n%s", out)
	}
	var authLogs, stubLogs bool
	for _, call := range strings.Split(fake.calls(t), "\n") {
		if !strings.Contains(call, " logs ") {
			continue
		}
		authLogs = authLogs || (strings.HasSuffix(call, " auth-service") && strings.Contains(call, "--tail=3000"))
		stubLogs = stubLogs || (strings.HasSuffix(call, " providerstub") && strings.Contains(call, "--tail=200"))
	}
	if !authLogs || !stubLogs {
		t.Errorf("want `compose logs --tail=3000 auth-service` and `--tail=200 providerstub` at failure (auth %v, stub %v):\n%s", authLogs, stubLogs, fake.calls(t))
	}
}

// Leg acp reads auth-service's own log: the corpus test runs in another process than auth-service, so a body written
// with the wrong writer for its route is visible only as the policy's ERROR line.
func TestAuthCorpusAcpLegFailsOnAuthServiceWriterViolations(t *testing.T) {
	t.Parallel()
	served, metrics := ownedServed, ownedMetrics
	known := `level=INFO msg="listener bound" component=auth-api-http address=127.0.0.1:8095`
	violation := `level=ERROR msg="policy: wrong body writer for the route; FastAPI writes this body the other way" route="POST /api/v1/auth/login"`
	for name, tc := range map[string]struct {
		logs, wantError string
	}{
		"clean log":        {logs: known},
		"empty log":        {wantError: "auth-service logs empty or unrecognised"},
		"unrecognised log": {logs: `level=INFO msg="something else"`, wantError: "auth-service logs empty or unrecognised"},
		"one violation":    {logs: known + "\n" + violation, wantError: "auth-service logged 1 body-writer violations"},
		"two violations":   {logs: known + "\n" + violation + "\n" + violation, wantError: "auth-service logged 2 body-writer violations"},
		"other error line": {logs: known + "\n" + `level=ERROR msg="api response: body could not be serialized"`},
	} {
		t.Run(name, func(t *testing.T) {
			_, out, err := runAcpLeg(t, "FAKE_SERVED="+served, "FAKE_METRICS="+metrics, "FAKE_AUTH_LOGS="+tc.logs)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(out, tc.wantError) {
					t.Fatalf("want a failure naming %q, got err=%v:\n%s", tc.wantError, err, out)
				}
				return
			}
			if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
				t.Fatalf("want a pass, got err=%v:\n%s", err, out)
			}
		})
	}
}

const credentialsRoutes = "/api/v1/auth/register,/api/v1/auth/verify,/api/v1/auth/resend-verification,/api/v1/auth/forgot-password,/api/v1/auth/reset-password,/api/v1/auth/change-password"

// CHAOS-13356: leg acp owns users from bring-up, as leg go-api does: the seeded users are copied by compose.yml's own
// auth-users-backfill one-shot (`users-backfill -insert-only`, users owned), then auth-service is recreated. No step
// flips the flag: nothing runs with AUTH_USERS_OWNED on its command line, no ad-hoc migrate copy, no extra grants pass.
func TestAuthCorpusAcpLegCopiesTheSeededUsersThroughTheOneShot(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
		t.Fatalf("want a pass, got err=%v:\n%s", err, out)
	}
	calls := fake.calls(t)
	backfill := strings.Index(calls, "run --rm --no-deps auth-users-backfill")
	restart := strings.Index(calls, "--force-recreate --no-build --wait --wait-timeout 300 auth-service")
	if backfill < 0 || restart < backfill {
		t.Fatalf("want the auth-users-backfill one-shot, then the auth-service restart; got positions %d %d:\n%s", backfill, restart, calls)
	}
	if strings.Count(calls, "users-backfill") != 1 {
		t.Errorf("want exactly one users-backfill run:\n%s", calls)
	}
	for _, banned := range []string{"AUTH_USERS_OWNED", "migrate auth users-backfill", "auth-grants"} {
		if strings.Contains(calls, banned) {
			t.Errorf("a docker call names %q: users are owned from bring-up, no step flips them:\n%s", banned, calls)
		}
	}
}

// go-api refuses users owned (compose.yml's default) without sessions, local login and credentials forwarded: leg acp
// writes every forwarded flag to the state before go-api's one start, and the fake docker's go-api refuses a start
// without them, so a script that started go-api before the probe, or turned the flags on one by one, fails here.
func TestAuthCorpusAcpLegStartsGoAPIOnceWithTheOwnedSet(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
		t.Fatalf("want a pass, got err=%v:\n%s", err, out)
	}
	if got := goAPIUps(t, fake); len(got) != 1 || got[0] != ownedFlags {
		t.Fatalf("go-api starts = %q, want one with %q", got, ownedFlags)
	}
	if !strings.Contains(out, "step 1e: up --build --wait go-api, forwarding sessions,local_login,credentials,social, users owned\n") {
		t.Errorf("want step 1e naming the forwarded set:\n%s", out)
	}
}

// auth-service owns users from bring-up: a leg where it does not serve credentials or social fails by name, after the
// required aggregates, and go-api never starts.
func TestAuthCorpusAcpLegFailsWhenAnOwnedAggregateIsNotServed(t *testing.T) {
	t.Parallel()
	for aggregate, served := range map[string]string{
		"credentials": requiredServed,
		"social":      strings.Replace(ownedServed, ",/api/v1/auth/social-login", "", 1),
	} {
		t.Run(aggregate, func(t *testing.T) {
			fake, out, err := runAcpLeg(t, "FAKE_SERVED="+served, "FAKE_METRICS="+ownedMetrics)
			if err == nil || !strings.Contains(out, "aggregate "+aggregate+" is not served by auth-service, which owns the users") {
				t.Fatalf("want a failure naming %s, got err=%v:\n%s", aggregate, err, out)
			}
			if ups := goAPIUps(t, fake); len(ups) != 0 {
				t.Errorf("go-api started: %q", ups)
			}
		})
	}
}

// The corpus seeds its users before the copy: leg acp runs the test in the background, which seeds, signals, and waits
// for the script to finish step 1f (the seeded users' copy) before it drives go-api.
func TestAuthCorpusAcpLegSeedsBeforeTheBackfillAndHandsTheForwardedSetToTheTest(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
		t.Fatalf("want a pass, got err=%v:\n%s", err, out)
	}
	calls := fake.calls(t)
	seeded, backfill := strings.Index(calls, "SEEDED\n"), strings.Index(calls, "users-backfill")
	if seeded < 0 || backfill < seeded {
		t.Fatalf("want the test's seed before users-backfill, got positions %d %d:\n%s", seeded, backfill, calls)
	}
	if !strings.Contains(calls, "FLIPPED sessions,local_login,credentials,social\n") {
		t.Errorf("want the test to be handed the forwarded set after step 1f:\n%s", calls)
	}
	if !strings.Contains(calls, "TESTENV forwarded=sessions,local_login,credentials,social owned=true\n") {
		t.Errorf("want the test told users are owned:\n%s", calls)
	}
	if strings.Index(calls, "FLIPPED") < backfill {
		t.Errorf("the test must be released only after the backfill:\n%s", calls)
	}
}

// CHAOS-13356: the run with users not owned is retired. AUTH_CORPUS_USERS_UNOWNED, AUTH_CORPUS_FORCE_SOCIAL and a caller's
// AUTH_USERS_OWNED other than true are refused by name on both legs, before any docker call and any temporary directory.
func TestAuthCorpusRetiresTheNotOwnedRun(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		leg, env, want string
	}{
		"unowned on acp":           {"acp", "AUTH_CORPUS_USERS_UNOWNED=1", "the not-owned run is retired"},
		"force social on acp":      {"acp", "AUTH_CORPUS_FORCE_SOCIAL=1", "the not-owned run is retired"},
		"unowned on go-api":        {"go-api", "AUTH_CORPUS_USERS_UNOWNED=1", "the not-owned run is retired"},
		"force social on go-api":   {"go-api", "AUTH_CORPUS_FORCE_SOCIAL=1", "the not-owned run is retired"},
		"caller flag off on acp":   {"acp", "AUTH_USERS_OWNED=false", "users are owned on every leg"},
		"caller flag off, go-api":  {"go-api", "AUTH_USERS_OWNED=false", "users are owned on every leg"},
		"caller flag empty on acp": {"acp", "AUTH_USERS_OWNED=", "users are owned on every leg"},
	} {
		t.Run(name, func(t *testing.T) {
			tmp := t.TempDir()
			fake, out, err := runLegArg(t, tc.leg, "TMPDIR="+tmp, tc.env)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("want the refusal naming %q, got err=%v:\n%s", tc.want, err, out)
			}
			if calls := fake.calls(t); calls != "" {
				t.Errorf("the refused run called docker:\n%s", calls)
			}
			if entries, readErr := os.ReadDir(tmp); readErr != nil || len(entries) != 0 {
				t.Errorf("the refused run left %d entries in its TMPDIR (%v)", len(entries), readErr)
			}
		})
	}
	_, out, err := runAcpLeg(t, "AUTH_USERS_OWNED=true", "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
		t.Errorf("a caller's AUTH_USERS_OWNED=true must run: err=%v\n%s", err, out)
	}
}

// The test fails the leg when it ends before it seeds.
func TestAuthCorpusAcpLegFailsWhenTheTestEndsBeforeSeeding(t *testing.T) {
	t.Parallel()
	_, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics, "FAKE_GO_TEST_EXITS=1")
	if err == nil || !strings.Contains(out, "the corpus test ended before it seeded") {
		t.Fatalf("want a failure naming the early end, got err=%v:\n%s", err, out)
	}
}

type overrideDoc struct {
	Networks map[string]any
	Services map[string]struct {
		Environment []string
		Ports       []string
		DependsOn   map[string]any `yaml:"depends_on"`
		Networks    any
	}
}

func parseOverride(t *testing.T, text string) overrideDoc {
	t.Helper()
	var doc overrideDoc
	if err := yaml.Unmarshal([]byte(text), &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func containsKey(m map[string]any, key string) bool { _, ok := m[key]; return ok }

func hasEnv(env []string, want string) bool {
	for _, entry := range env {
		if entry == want {
			return true
		}
	}
	return false
}

// go-api and auth-service both send their mail to the corpus mail sink by its service name, and the sink is a service of
// the leg's own project on the networks both reach: no address, no host gateway. CHAOS-13107: auth-service sends the
// credentials mail on both legs (compose.yml forwards credentials on leg go-api too), so its mail settings and the
// sink's two networks are the main override's.
func TestAuthCorpusPlanesSendMailToTheSinkServiceByName(t *testing.T) {
	mainText, acpText := readRepoFile(t, "ci", "auth_corpus_external.override.yml"), readRepoFile(t, "ci", "auth_corpus_external.acp.override.yml")
	main := parseOverride(t, mainText)
	if !hasEnv(main.Services["go-api"].Environment, "SMTP_HOST=smtpsink") || !hasEnv(main.Services["go-api"].Environment, "SMTP_PORT=2525") {
		t.Errorf("go-api must send mail to smtpsink:2525: %v", main.Services["go-api"].Environment)
	}
	for _, want := range []string{"EMAIL_PROVIDER=smtp", "EMAIL_FROM_ADDRESS", "SMTP_HOST=smtpsink", "SMTP_PORT=2525", "APP_BASE_URL=https://app.example.test/"} {
		if !hasEnv(main.Services["auth-service"].Environment, want) {
			t.Errorf("auth-service environment lacks %q: %v", want, main.Services["auth-service"].Environment)
		}
	}
	if _, ok := main.Services["smtpsink"]; !ok {
		t.Fatal("the main override has no smtpsink service")
	}
	for _, name := range []string{"default", "auth_plane"} {
		if networks, _ := main.Services["smtpsink"].Networks.(map[string]any); networks == nil || !containsKey(networks, name) {
			t.Errorf("smtpsink is not on the %s network: %v", name, main.Services["smtpsink"].Networks)
		}
	}
	for _, service := range []struct {
		doc  overrideDoc
		name string
	}{{main, "go-api"}, {main, "auth-service"}} {
		if _, ok := service.doc.Services[service.name].DependsOn["smtpsink"]; !ok {
			t.Errorf("%s does not wait for smtpsink", service.name)
		}
	}
	for name, text := range map[string]string{"auth_corpus_external.override.yml": mainText, "auth_corpus_external.acp.override.yml": acpText} {
		for _, line := range strings.Split(text, "\n") {
			if strings.Contains(line, "SMTP_HOST=") && !strings.HasSuffix(strings.TrimSpace(line), "SMTP_HOST=smtpsink") {
				t.Errorf("%s: SMTP_HOST must be the sink's service name: %q", name, line)
			}
		}
	}
}

// The sink's read API is published on loopback only, on an ephemeral host port.
func TestAuthCorpusSinkReadAPIIsPublishedOnLoopbackOnly(t *testing.T) {
	ports := parseOverride(t, readRepoFile(t, "ci", "auth_corpus_external.override.yml")).Services["smtpsink"].Ports
	if len(ports) != 1 || ports[0] != "127.0.0.1::9090" {
		t.Fatalf("smtpsink ports = %q, want exactly [127.0.0.1::9090]", ports)
	}
}

// The script reads the sink's published port, fails the leg when the read API does not answer, and hands the test its URL
// on every leg.
func TestAuthCorpusScriptHandsTheTestTheSinkReadAPI(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics)
	if err != nil || !strings.Contains(out, "AUTH CORPUS EXTERNAL (acp) PASSED") {
		t.Fatalf("want a pass, got err=%v:\n%s", err, out)
	}
	calls := fake.calls(t)
	if !strings.Contains(calls, " port smtpsink 9090") || !strings.Contains(calls, "SMTPADMIN http://127.0.0.1:12345\n") {
		t.Errorf("want the sink's port read and exported to the test:\n%s", calls)
	}
	fake, out, err = runLegArg(t, "go-api")
	if err != nil {
		t.Fatalf("leg go-api: %v\n%s", err, out)
	}
	if calls := fake.calls(t); !strings.Contains(calls, "SMTPADMIN http://127.0.0.1:12345\n") {
		t.Errorf("leg go-api must read the sink too:\n%s", calls)
	}
	_, out, err = runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics, "FAKE_SINK_DOWN=1", "AUTH_CORPUS_SINK_TRIES=2")
	if err == nil || !strings.Contains(out, "the corpus mail sink's read API does not answer") {
		t.Fatalf("want the leg to fail closed on a silent sink, got err=%v:\n%s", err, out)
	}
}

// Every leg runs the test as a compiled binary and, when the script fails while the test waits, cleanup kills
// that pid: no test process outlives the script (it would hold the mail sink's port).
func TestAuthCorpusAcpLegKillsTheTestItself(t *testing.T) {
	t.Parallel()
	fake, out, err := runAcpLeg(t, "FAKE_SERVED="+ownedServed, "FAKE_METRICS="+ownedMetrics, "FAKE_FAIL_BACKFILL=1")
	if err == nil || !strings.Contains(out, "users-backfill failed") {
		t.Fatalf("want the backfill failure, got err=%v:\n%s", err, out)
	}
	compile, readErr := os.ReadFile(fake.record + ".compile")
	if readErr != nil || !strings.Contains(string(compile), "-o ") {
		t.Fatalf("want the test compiled to a binary, got %q (%v)", compile, readErr)
	}
	raw, readErr := os.ReadFile(fake.record + ".testpid")
	if readErr != nil {
		t.Fatalf("the test binary never ran: %v\n%s", readErr, out)
	}
	pid, convErr := strconv.Atoi(strings.TrimSpace(string(raw)))
	if convErr != nil {
		t.Fatal(convErr)
	}
	deadline := time.Now().Add(5 * time.Second)
	for syscall.Kill(pid, 0) == nil {
		if time.Now().After(deadline) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Fatalf("the test process %d outlived the script", pid)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// auth-service reads AUTH_AUTO_CREATE_ORG_ON_REGISTER on every request, as go-api does, so a corpus case that sets it
// must reach both: on leg acp the set recreates auth-service too (with the state, so users stay owned), and no other
// variable, and no other leg, recreates it.
func TestAuthCorpusSetEnvOfTheAutoOrgVariableAlsoRecreatesAuthServiceOnLegAcp(t *testing.T) {
	fake := newFakeDocker(t)
	_, env := setEnvFixture(t, fake)
	if out, code := runSetEnv(t, append(env, "AUTH_CORPUS_LEG=acp"), "AUTH_AUTO_CREATE_ORG_ON_REGISTER", " OFF "); code != 0 {
		t.Fatalf("set on leg acp: exit %d: %s", code, out)
	}
	calls := fake.calls(t)
	if !strings.Contains(calls, "up --detach --no-deps --force-recreate --no-build go-api") {
		t.Errorf("go-api was not recreated; calls:\n%s", calls)
	}
	if !strings.Contains(calls, "--force-recreate --no-build --wait --wait-timeout 120 auth-service") {
		t.Errorf("auth-service was not recreated and awaited; calls:\n%s", calls)
	}
}

// CHAOS-13107: compose.yml forwards sign-up (AUTH_PROXY_CREDENTIALS) to auth-service on leg go-api too, so the auto-org
// variable recreates auth-service on both legs; any other variable recreates go-api only.
func TestAuthCorpusSetEnvRecreatesAuthServiceOnlyForTheAutoOrgVariable(t *testing.T) {
	for name, c := range map[string]struct {
		leg, variable string
		touched       bool
	}{
		"other variable on acp":      {"acp", "X_NAME", false},
		"other variable on go-api":   {"go-api", "X_NAME", false},
		"auto-org on the go-api leg": {"go-api", "AUTH_AUTO_CREATE_ORG_ON_REGISTER", true},
		"auto-org on the acp leg":    {"acp", "AUTH_AUTO_CREATE_ORG_ON_REGISTER", true},
	} {
		fake := newFakeDocker(t)
		_, env := setEnvFixture(t, fake)
		if out, code := runSetEnv(t, append(env, "AUTH_CORPUS_LEG="+c.leg), c.variable, "v"); code != 0 {
			t.Fatalf("%s: exit %d: %s", name, code, out)
		}
		if calls := fake.calls(t); strings.Contains(calls, "auth-service") != c.touched {
			t.Errorf("%s: auth-service touched = %v, want %v; calls:\n%s", name, !c.touched, c.touched, calls)
		}
	}
}

// The two images the corpus builds for itself carry the project in their tag, and the trap that removes the project removes
// exactly those two tags by name after `down`: no prune, no other image (the dev stack's :local images are not the run's).
func TestAuthCorpusCleanupRemovesExactlyTheProjectsOwnBuiltImagesAfterDown(t *testing.T) {
	for _, leg := range []string{"go-api", "acp"} {
		fake := newFakeDocker(t)
		cmd := exec.Command("bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), leg)
		cmd.Env = fake.env("FAKE_FAIL_UP=1")
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("%s: the failing up must fail the script: %s", leg, out)
		}
		calls := fake.calls(t)
		fields := strings.Fields(calls[strings.Index(calls, "compose -p "):])
		project := fields[2]
		if !strings.HasPrefix(project, "authcorpus") {
			t.Fatalf("%s: project %q", leg, project)
		}
		down := strings.Index(calls, " down --volumes")
		var removals []string
		for _, line := range strings.Split(strings.TrimSpace(calls), "\n") {
			if strings.HasPrefix(line, "image ") || strings.HasPrefix(line, "rmi ") || strings.Contains(line, "prune") || strings.HasPrefix(line, "system ") {
				removals = append(removals, line)
			}
		}
		want := []string{"image rm authcorpus-providerstub:" + project, "image rm authcorpus-smtpsink:" + project}
		if strings.Join(removals, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: image commands:\n%s\nwant:\n%s", leg, strings.Join(removals, "\n"), strings.Join(want, "\n"))
		}
		if down < 0 || strings.Index(calls, want[0]) < down || strings.Index(calls, want[1]) < down {
			t.Errorf("%s: the images are not removed after `down`:\n%s", leg, calls)
		}
	}
}

// gate_keyed narrows only the sessions stub: since CHAOS-13356 no aggregate is kept on go-api while users are not owned,
// so a served credentials or social mount stays served, and an unserved one stays unserved (classify then fails it).
func TestAuthCorpusKeyedGateLeavesTheOwnedAggregatesAlone(t *testing.T) {
	for _, aggregate := range []string{"credentials", "social", "oidc"} {
		for _, probed := range []string{"served", "not served"} {
			out, err := gateFor(t, aggregate, "1", probed)
			if err != nil || !strings.Contains(out, "PROBED="+probed+"\n") {
				t.Errorf("%s %s: want PROBED unchanged, got err=%v:\n%s", aggregate, probed, err, out)
			}
		}
	}
}

// A partly mounted credentials aggregate fails in probe, owned or not, before the gate runs.
func TestAuthCorpusPartlyMountedCredentialsFailTheLeg(t *testing.T) {
	_, out, err := runAcpLeg(t, "FAKE_SERVED=/api/v1/auth/refresh,/api/v1/auth/logout,/api/v1/auth/validate,/api/v1/auth/switch-org,/api/v1/auth/login,/api/v1/auth/register")
	if err == nil || !strings.Contains(out, "auth-service serves 1 of the 6 routes of aggregate credentials") {
		t.Fatalf("want a partial-mount failure, got err=%v:\n%s", err, out)
	}
}

// CHAOS-13356: the script has no step that runs or turns users not owned: no USERS_OWNED variable, no flip function,
// no "not owned yet" narrowing, no forced-social path, no AUTH_USERS_OWNED assignment or set_env call, and one seed copy.
func TestAuthCorpusScriptHasNoNotOwnedStep(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"))
	if err != nil {
		t.Fatal(err)
	}
	// An assignment of the flag: a statement, an export, a one-command prefix, or a compose -e.
	assign := regexp.MustCompile(`^(export +)?AUTH_USERS_OWNED=|-e AUTH_USERS_OWNED|AUTH_USERS_OWNED=\S+ +(timeout|docker|bash) `)
	var calls int
	for number, line := range strings.Split(string(raw), "\n") {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(trim, "#") {
			continue
		}
		for _, banned := range []string{"USERS_OWNED=0", "USERS_OWNED=1", "owned_flip", "not owned yet", "FORCE_SOCIAL=", "auth_corpus_set_env.sh"} {
			if strings.Contains(trim, banned) {
				t.Errorf("line %d holds %q: %s", number+1, banned, trim)
			}
		}
		if assign.MatchString(trim) {
			t.Errorf("line %d assigns AUTH_USERS_OWNED: %s", number+1, trim)
		}
		if trim == "owned_seed_copy" {
			calls++
		}
	}
	if calls != 1 {
		t.Errorf("want exactly one top-level owned_seed_copy call, got %d", calls)
	}
}

// local_login keeps today's rule: mounted means served, and it is required. Its mount is only real when auth-service
// has the lockout key, so the corpus env must keep setting it.
func TestAuthCorpusLocalLoginStaysRequiredAndKeyed(t *testing.T) {
	t.Parallel()
	_, out, err := runAcpLeg(t, "FAKE_SERVED=/api/v1/auth/refresh,/api/v1/auth/logout,/api/v1/auth/validate,/api/v1/auth/switch-org")
	if err == nil || !strings.Contains(out, "required aggregate local_login is not served by auth-service") {
		t.Fatalf("want local_login required, got err=%v:\n%s", err, out)
	}
	raw, err := os.ReadFile(filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `printf 'export AUTH_LOGIN_LOCKOUT_KEY=%q\n' "${LOGIN_LOCKOUT_KEY}"`) {
		t.Error("the corpus env no longer sets AUTH_LOGIN_LOCKOUT_KEY")
	}
}

// gateSessions runs the script's gate_keyed function alone for the sessions aggregate with SESSIONS_KEYED set inside the
// shell, never by the caller env.
func gateSessions(t *testing.T, keyed, probed string, callerEnv ...string) (string, error) {
	t.Helper()
	script := filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh")
	prog := `die() { printf 'ERROR: %s\n' "$1"; exit 1; }
eval "$(sed -n '/^gate_keyed() {$/,/^}$/p' "$1")"
declare -F gate_keyed >/dev/null || { echo "the script defines no gate_keyed"; exit 2; }
SESSIONS_KEYED="$2"; PROBED="$3"
gate_keyed sessions
printf 'PROBED=%s\n' "${PROBED}"`
	cmd := exec.Command("env", append([]string{"-u", "SESSIONS_KEYED"}, "bash", "-c", prog, "x", script, keyed, probed)...)
	cmd.Env = append(os.Environ(), callerEnv...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// Without the session keys auth-service mounts refresh and logout on a 503 stub, which answers OPTIONS 405 like the
// real routes: mounted is not served until the keys are set.
func TestAuthCorpusSessionsGateNeedsMountAndKeys(t *testing.T) {
	for name, tc := range map[string]struct{ keyed, probed, want string }{
		"keyed and mounted is served":          {keyed: "1", probed: "served", want: "PROBED=served"},
		"unkeyed and mounted is a stub":        {keyed: "0", probed: "served", want: "PROBED=not keyed"},
		"unkeyed and unmounted stays unserved": {keyed: "0", probed: "not served", want: "PROBED=not served"},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := gateSessions(t, tc.keyed, tc.probed)
			if err != nil || !strings.Contains(out, tc.want) {
				t.Fatalf("want %q, got err=%v:\n%s", tc.want, err, out)
			}
		})
	}
}

// The no-keys leg meets the refresh and logout stubs: it must still fail by name on sessions, not on local_login.
func TestAuthCorpusNoKeysLegFailsOnSessionsWhenTheStubsAreMounted(t *testing.T) {
	_, out, err := runAcpLeg(t, "AUTH_CORPUS_OMIT_AUTH_KEYS=1", "FAKE_SERVED=/api/v1/auth/refresh,/api/v1/auth/logout,/api/v1/auth/validate,/api/v1/auth/switch-org")
	if err == nil || !strings.Contains(out, "required aggregate sessions is not served by auth-service") {
		t.Fatalf("want the leg to fail on sessions, got err=%v:\n%s", err, out)
	}
	if !strings.Contains(out, "probe sessions: mounted, not keyed") {
		t.Errorf("want the stub named as not keyed:\n%s", out)
	}
}

// SESSIONS_KEYED follows the script's own key choice and is never read from the caller env.
func TestAuthCorpusSessionsKeyedIsScriptInternal(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"))
	if err != nil {
		t.Fatal(err)
	}
	var one, zero int
	for _, line := range strings.Split(string(raw), "\n") {
		trim := strings.TrimSpace(line)
		switch {
		case trim == "SESSIONS_KEYED=1":
			one++
		case trim == `[ -z "${AUTH_CORPUS_OMIT_AUTH_KEYS:-}" ] || SESSIONS_KEYED=0`:
			zero++
		case strings.Contains(trim, "SESSIONS_KEYED:-"):
			t.Errorf("SESSIONS_KEYED must not be read from the caller env: %s", trim)
		case strings.Contains(trim, "SESSIONS_KEYED=") && !strings.HasPrefix(trim, "#") && !strings.HasPrefix(trim, "local "):
			t.Errorf("unexpected SESSIONS_KEYED setter: %s", trim)
		}
	}
	if one != 1 || zero != 1 {
		t.Errorf("want exactly one unconditional SESSIONS_KEYED=1 and one key-choice SESSIONS_KEYED=0, got %d and %d", one, zero)
	}
}

func runLegArg(t *testing.T, leg string, extra ...string) (fakeDocker, string, error) {
	t.Helper()
	fake := newFakeDocker(t)
	fake.withCurl(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), leg)
	cmd.Env = fake.env(extra...)
	out, err := cmd.CombinedOutput()
	return fake, string(out), err
}

// gateFor runs the script's gate_keyed function alone for AGGREGATE with SESSIONS_KEYED and PROBED set inside the shell.
func gateFor(t *testing.T, aggregate, keyed, probed string) (string, error) {
	t.Helper()
	script := filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh")
	prog := `die() { printf 'ERROR: %s\n' "$1"; exit 1; }
eval "$(sed -n '/^gate_keyed() {$/,/^}$/p' "$1")"
declare -F gate_keyed >/dev/null || { echo "the script defines no gate_keyed"; exit 2; }
SESSIONS_KEYED="$2"; PROBED="$3"
gate_keyed "$4"
printf 'PROBED=%s\n' "${PROBED}"`
	out, err := exec.Command("env", "-u", "SESSIONS_KEYED", "bash", "-c", prog, "x", script, keyed, probed, aggregate).CombinedOutput()
	return string(out), err
}

// AUTH_CORPUS_FORCE_SOCIAL is a corpus-harness name: it lives in ci/ scripts and test files only, never in a production Go
// file or a chart (a leaked switch would forward social without the posture where it is read).
func TestAuthCorpusForceSocialNameStaysOutOfProductionCodeAndCharts(t *testing.T) {
	t.Parallel()
	root := authProofRoot(t)
	var leaks []string
	for _, base := range []string{"internal", "cmd", "deploy", "compose.yml"} {
		_ = filepath.WalkDir(filepath.Join(root, base), func(path string, entry os.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return nil
			}
			if strings.HasSuffix(path, "_test.go") {
				return nil
			}
			ext := filepath.Ext(path)
			if ext != ".go" && ext != ".yaml" && ext != ".yml" && ext != ".tpl" && ext != ".json" && ext != ".sh" {
				return nil
			}
			raw, readErr := os.ReadFile(path)
			if readErr == nil && strings.Contains(string(raw), "AUTH_CORPUS_FORCE_SOCIAL") {
				leaks = append(leaks, strings.TrimPrefix(path, root+"/"))
			}
			return nil
		})
	}
	if len(leaks) > 0 {
		t.Errorf("AUTH_CORPUS_FORCE_SOCIAL appears outside ci/ scripts and test files: %v", leaks)
	}
}

// CHAOS-13107: compose.yml routes go-api's auth aggregates through auth-service, as production does (sessions, local
// login, credentials and social; OIDC and SAML off). On leg go-api the script reads each of go-api's AUTH_PROXY_* keys,
// one by one, as compose renders them for the leg and hands the corpus exactly the aggregates that are "true", so it
// classifies auth-service's answers (authrows) instead of comparing them as go-api's own. go-api's own start-up rules
// are the script's too: an aggregate without sessions, and OIDC, SAML or OAuth (no corpus rows), fail the leg by name.
// CHAOS-13356: go-api must render AUTH_USERS_OWNED true (every leg runs users owned), and with it sessions, local login
// and credentials forwarded.
func TestAuthCorpusGoAPILegForwardsSessionsWhenComposeRoutesThem(t *testing.T) {
	t.Parallel()
	env := func(pairs string) string {
		return `{"services":{"go-api":{"environment":{` + pairs + `}},"auth-service":{"environment":{"AUTH_TOKEN_ISSUER_URL":"https://auth.corpus.example","AUTH_SIGNING_KEY_ID":"auth-signing-corpus"}}}}`
	}
	const prodSet = `"AUTH_PROXY_SESSIONS":"true","AUTH_PROXY_LOCAL_LOGIN":"true","AUTH_PROXY_CREDENTIALS":"true","AUTH_PROXY_SOCIAL":"true"`
	const owned = `,"AUTH_USERS_OWNED":"true"`
	const notOwned = "users are owned on every leg"
	for _, tc := range []struct {
		name, config, want, refusal string
	}{
		{"the prod set", env(prodSet + owned), "sessions,local_login,credentials,social", ""},
		{"the prod set, OIDC and SAML off", env(prodSet + owned + `,"AUTH_PROXY_OIDC":"false","AUTH_PROXY_SAML":null`), "sessions,local_login,credentials,social", ""},
		{"owned without social", env(`"AUTH_PROXY_SESSIONS":"true","AUTH_PROXY_LOCAL_LOGIN":"true","AUTH_PROXY_CREDENTIALS":"true"` + owned), "sessions,local_login,credentials", ""},
		{"the prod set, users not owned", env(prodSet + `,"AUTH_USERS_OWNED":"false"`), "", notOwned},
		{"the prod set, owned unset", env(prodSet), "", notOwned},
		{"no environment", `{"services":{"go-api":{}}}`, "", notOwned},
		{"sessions only", env(`"AUTH_PROXY_SESSIONS":"true"` + owned), "", "AUTH_USERS_OWNED=true without AUTH_PROXY_LOCAL_LOGIN"},
		{"sessions and local login", env(`"AUTH_PROXY_SESSIONS":"true","AUTH_PROXY_LOCAL_LOGIN":"true","AUTH_PROXY_CREDENTIALS":"false"` + owned), "", "AUTH_USERS_OWNED=true without AUTH_PROXY_CREDENTIALS"},
		// CHAOS-13154: go-api trusts auth-service's tokens only; with users owned it refuses to start without sessions.
		{"sessions off", env(`"AUTH_PROXY_SESSIONS":"false"` + owned), "", "AUTH_USERS_OWNED=true without AUTH_PROXY_SESSIONS"},
		{"local login without sessions", env(`"AUTH_PROXY_LOCAL_LOGIN":"true"` + owned), "", "AUTH_PROXY_LOCAL_LOGIN=true without AUTH_PROXY_SESSIONS"},
		{"OIDC on", env(prodSet + owned + `,"AUTH_PROXY_OIDC":"true"`), "", "AUTH_PROXY_OIDC=true"},
		{"SAML on", env(prodSet + owned + `,"AUTH_PROXY_SAML":"true"`), "", "AUTH_PROXY_SAML=true"},
		{"AUTH_PROXY_OAUTH on dies", env(prodSet + owned + `,"AUTH_PROXY_OAUTH":"true"`), "", "AUTH_PROXY_OAUTH=true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeDocker(t)
			fake.withCurl(t)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
			cmd.Env = fake.env("FAKE_COMPOSE_CONFIG=" + tc.config)
			out, err := cmd.CombinedOutput()
			if tc.refusal != "" {
				if err == nil || !strings.Contains(string(out), tc.refusal) {
					t.Fatalf("want the refusal naming %q, got err=%v:\n%s", tc.refusal, err, out)
				}
				if _, statErr := os.Stat(fake.record + ".forwarded"); statErr == nil {
					t.Error("the corpus test ran")
				}
				return
			}
			if err != nil {
				t.Fatalf("leg go-api failed: %v\n%s", err, out)
			}
			if !strings.Contains(fake.calls(t), " config --format json") {
				t.Errorf("leg go-api never read go-api's environment from the rendered compose config; calls:\n%s", fake.calls(t))
			}
			raw, err := os.ReadFile(fake.record + ".forwarded")
			if err != nil {
				t.Fatalf("the corpus test never ran: %v\n%s", err, out)
			}
			if got := strings.TrimSpace(string(raw)); got != tc.want {
				t.Errorf("leg go-api hands the corpus DEVHEALTH_AUTH_ORACLE_FORWARDED=%q, want %q", got, tc.want)
			}
			if owned, _ := os.ReadFile(fake.record + ".usersowned"); strings.TrimSpace(string(owned)) != "true" {
				t.Errorf("leg go-api hands the corpus DEVHEALTH_AUTH_ORACLE_USERS_OWNED=%q, want true", owned)
			}
		})
	}
}

// CHAOS-13107: compose.yml has auth-service own users (AUTH_USERS_OWNED, as production's phase 4). The corpus seeds its
// users into public.users, so leg go-api runs the owned hand-off of leg acp: the test seeds and waits, the script copies
// the seeded users (compose.yml's auth-users-backfill one-shot: `users-backfill -insert-only`, users owned; CHAOS-13356),
// recreates auth-service, and hands the test the forwarded set; the test is told users are owned. go-api's rule is the
// script's too: users owned needs sessions, local login and credentials forwarded.
func TestAuthCorpusGoAPILegRunsTheOwnedHandOffWhenComposeOwnsUsers(t *testing.T) {
	t.Parallel()
	const prodSet = `"AUTH_PROXY_SESSIONS":"true","AUTH_PROXY_LOCAL_LOGIN":"true","AUTH_PROXY_CREDENTIALS":"true","AUTH_PROXY_SOCIAL":"true"`
	env := func(pairs string) string {
		return `{"services":{"go-api":{"environment":{` + pairs + `}},"auth-service":{"environment":{"AUTH_TOKEN_ISSUER_URL":"https://auth.corpus.example","AUTH_SIGNING_KEY_ID":"auth-signing-corpus"}}}}`
	}
	t.Run("owned", func(t *testing.T) {
		fake := newFakeDocker(t)
		fake.withCurl(t)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
		cmd.Env = fake.env("FAKE_COMPOSE_CONFIG=" + env(prodSet+`,"AUTH_USERS_OWNED":"true"`))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("leg go-api failed: %v\n%s", err, out)
		}
		calls := fake.calls(t)
		for _, want := range []string{
			"TESTENV forwarded=sessions,local_login,credentials,social owned=true",
			"SEEDED",
			"FLIPPED sessions,local_login,credentials,social",
		} {
			if !strings.Contains(calls, want) {
				t.Errorf("no %q in the calls:\n%s", want, calls)
			}
		}
		seeded, backfill := strings.Index(calls, "SEEDED"), strings.Index(calls, "run --rm --no-deps auth-users-backfill")
		flipped := strings.Index(calls, "FLIPPED")
		if backfill < 0 || seeded > backfill || backfill > flipped {
			t.Errorf("users-backfill must run after the seed and before the hand-off; calls:\n%s", calls)
		}
		// The copy is compose.yml's own one-shot, not an ad-hoc run of migrate, and no call names the flag.
		if !strings.Contains(calls, "run --rm --no-deps auth-users-backfill") || strings.Contains(calls, "migrate auth users-backfill") ||
			strings.Contains(calls, "AUTH_USERS_OWNED") {
			t.Errorf("the seeded users were not copied by the auth-users-backfill one-shot; calls:\n%s", calls)
		}
		if _, statErr := os.Stat(fake.record + ".owned"); statErr != nil {
			t.Error("auth-service was not recreated after the backfill")
		}
	})
	t.Run("owned without credentials", func(t *testing.T) {
		fake := newFakeDocker(t)
		fake.withCurl(t)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
		cmd.Env = fake.env("FAKE_COMPOSE_CONFIG=" + env(`"AUTH_PROXY_SESSIONS":"true","AUTH_PROXY_LOCAL_LOGIN":"true","AUTH_USERS_OWNED":"true"`))
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "AUTH_USERS_OWNED=true without AUTH_PROXY_CREDENTIALS") {
			t.Fatalf("want the refusal by name, got err=%v:\n%s", err, out)
		}
	})
}

// CHAOS-13107: with sessions forwarded the corpus checks each answer's session_access_token against auth-service's issuer
// (authrows.SessionAccessTokenErr): the script hands it the issuer as compose renders it, and refuses a leg that names none.
// CHAOS-13154: a leg without sessions forwarded is refused before the corpus runs (the venue mints under that issuer).
func TestAuthCorpusHandsTheCorpusAuthServicesIssuerWhenSessionsAreForwarded(t *testing.T) {
	t.Parallel()
	const goAPIOwnedEnv = `"AUTH_PROXY_SESSIONS":"true","AUTH_PROXY_LOCAL_LOGIN":"true","AUTH_PROXY_CREDENTIALS":"true","AUTH_USERS_OWNED":"true"`
	const issuer = "https://auth.corpus.example"
	for _, tc := range []struct {
		name, config, want string
		refusal            string
	}{
		{"sessions on", `{"services":{"go-api":{"environment":{` + goAPIOwnedEnv + `}},"auth-service":{"environment":{"AUTH_TOKEN_ISSUER_URL":"` + issuer + `","AUTH_SIGNING_KEY_ID":"auth-signing-corpus"}}}}`, issuer, ""},
		// CHAOS-13154: without sessions forwarded the leg is refused before the corpus runs (go-api's users-owned rule).
		{"sessions off", `{"services":{"go-api":{"environment":{"AUTH_PROXY_SESSIONS":"false","AUTH_USERS_OWNED":"true"}},"auth-service":{"environment":{"AUTH_TOKEN_ISSUER_URL":"` + issuer + `"}}}}`, "", "AUTH_USERS_OWNED=true without AUTH_PROXY_SESSIONS"},
		{"sessions on, no issuer", `{"services":{"go-api":{"environment":{` + goAPIOwnedEnv + `}},"auth-service":{"environment":{}}}}`, "", "auth-service names no AUTH_TOKEN_ISSUER_URL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeDocker(t)
			fake.withCurl(t)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
			cmd.Env = fake.env("FAKE_COMPOSE_CONFIG=" + tc.config)
			out, err := cmd.CombinedOutput()
			if tc.refusal != "" {
				if err == nil || !strings.Contains(string(out), tc.refusal) {
					t.Fatalf("want the refusal by name, got err=%v:\n%s", err, out)
				}
				if _, statErr := os.Stat(fake.record + ".issuer"); statErr == nil {
					t.Error("the corpus test ran without the issuer")
				}
				return
			}
			if err != nil {
				t.Fatalf("leg go-api failed: %v\n%s", err, out)
			}
			raw, err := os.ReadFile(fake.record + ".issuer")
			if err != nil {
				t.Fatalf("the corpus test never ran: %v\n%s", err, out)
			}
			if got := strings.TrimSpace(string(raw)); got != tc.want {
				t.Errorf("leg go-api hands the corpus DEVHEALTH_AUTH_ORACLE_SESSION_ISSUER=%q, want %q", got, tc.want)
			}
		})
	}
}

// CHAOS-13154: the venue mints its seed tokens under auth-service's signing key. The script copies the key out of
// auth-service into a mode 0600 file of a mode 0700 directory in the run's private directory, hands the test only its
// path and auth-service's key id, never shows the key, and removes the file on exit.
func TestAuthCorpusVenueSigningKeyIsAPrivateFileOfTheRun(t *testing.T) {
	t.Parallel()
	acp := []string{"FAKE_SERVED=" + ownedServed, "FAKE_METRICS=" + ownedMetrics}
	for leg, extra := range map[string][]string{"go-api": nil, "acp": acp} {
		t.Run(leg, func(t *testing.T) {
			fake := newFakeDocker(t)
			fake.withCurl(t)
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), leg)
			cmd.Env = fake.env(extra...)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("leg %s failed: %v\n%s", leg, err, out)
			}
			raw, err := os.ReadFile(fake.record + ".signing")
			if err != nil {
				t.Fatalf("the corpus test never ran: %v\n%s", err, out)
			}
			fields := strings.Fields(strings.TrimSpace(string(raw)))
			if len(fields) != 4 || fields[1] != "auth-signing-corpus" || fields[2] != "600" || fields[3] != "700" ||
				filepath.Base(fields[0]) != "signing.pem" {
				t.Fatalf("the test was handed %q, want <dir>/signing.pem, key id auth-signing-corpus, file 600, dir 700", raw)
			}
			if content, _ := os.ReadFile(fake.record + ".signingcontent"); strings.TrimSpace(string(content)) != fakeSigningPEM {
				t.Errorf("the key file the test read holds %q, want auth-service's key", content)
			}
			if _, statErr := os.Stat(fields[0]); !os.IsNotExist(statErr) {
				t.Errorf("the key file %s is left after the run: %v", fields[0], statErr)
			}
			if _, statErr := os.Stat(filepath.Dir(fields[0])); !os.IsNotExist(statErr) {
				t.Errorf("the key directory is left after the run: %v", statErr)
			}
			calls := fake.calls(t)
			if !strings.Contains(calls, " cp auth-service:/run/auth/signing/envelope-private-key.pem "+fields[0]) {
				t.Errorf("the key was not copied from auth-service's key file to the handed path; calls:\n%s", calls)
			}
			for name, text := range map[string]string{"output": string(out), "docker calls": calls} {
				if strings.Contains(text, fakeSigningPEM) {
					t.Errorf("the key appears in the %s", name)
				}
			}
		})
	}
}

// CHAOS-13520: with AUTH_CORPUS_PREBUILT_TAG (the images the CI bake step built and loaded), `up` runs --no-build (a missing image
// fails, nothing builds), the trap removes the stub images of that tag, and a tag that is not a plain image tag is refused.
func TestAuthCorpusPrebuiltImagesAreUsedAndNotRebuilt(t *testing.T) {
	fake := newFakeDocker(t)
	cmd := exec.Command("bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
	cmd.Env = fake.env("FAKE_FAIL_UP=1", "AUTH_CORPUS_PREBUILT_TAG=ci-prebuilt")
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("the failing up must fail the script: %s", out)
	}
	calls := fake.calls(t)
	var ups, removals []string
	for _, line := range strings.Split(strings.TrimSpace(calls), "\n") {
		if strings.Contains(line, " up ") {
			ups = append(ups, line)
		}
		if strings.HasPrefix(line, "image ") {
			removals = append(removals, line)
		}
	}
	if len(ups) == 0 {
		t.Fatalf("no `compose up` call:\n%s", calls)
	}
	for _, u := range ups {
		if !strings.Contains(u, " up --no-build ") || strings.Contains(u, " --build ") {
			t.Errorf("a prebuilt run must `up --no-build`, got %q", u)
		}
	}
	want := []string{"image rm authcorpus-providerstub:ci-prebuilt", "image rm authcorpus-smtpsink:ci-prebuilt"}
	if strings.Join(removals, "\n") != strings.Join(want, "\n") {
		t.Errorf("image commands:\n%s\nwant:\n%s", strings.Join(removals, "\n"), strings.Join(want, "\n"))
	}
	bad := exec.Command("bash", filepath.Join(authProofRoot(t), "ci", "auth_corpus_external.sh"), "go-api")
	bad.Env = fake.env("AUTH_CORPUS_PREBUILT_TAG=Bad Tag")
	if out, err := bad.CombinedOutput(); err == nil || !strings.Contains(string(out), "AUTH_CORPUS_PREBUILT_TAG must be a lower-case image tag") {
		t.Errorf("a bad AUTH_CORPUS_PREBUILT_TAG must be refused by name, got err=%v:\n%s", err, out)
	}
}
