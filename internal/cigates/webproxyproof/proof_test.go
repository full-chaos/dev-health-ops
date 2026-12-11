package webproxyproof_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func authProofRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the test directory")
		}
		dir = parent
	}
}

// CHAOS-10230: the Web -> go-api -> auth-service proof starts go-api beside auth-service in its
// own compose project. go-api carries a fixed network subnet, host ports and dependencies with
// fixed container names; none may reach the host's namespace.
func TestAuthWebProxyProofStackHasNoHostGlobalName(t *testing.T) {
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is not installed")
	}
	if err := exec.Command("docker", "compose", "version").Run(); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("docker is installed but its compose plugin is not usable in CI: %v", err)
		}
		t.Skip("the docker compose plugin is not installed")
	}
	root := authProofRoot(t)
	script, err := os.ReadFile(filepath.Join(root, "ci", "check_auth_web_proxy_compose.sh"))
	if err != nil {
		t.Fatal(err)
	}
	line := regexp.MustCompile(`docker compose -p "\$\{PROJECT\}"([^\n]*) "\$@"`).FindSubmatch(script)
	if line == nil {
		t.Fatal("the proof's compose() wrapper moved")
	}
	args := []string{"compose", "-p", "authwebproofx"}
	for _, m := range regexp.MustCompile(`-f "\$\{(ROOT|SCRIPT_DIR)\}/([^"]+)"`).FindAllStringSubmatch(string(line[1]), -1) {
		base := root
		if m[1] == "SCRIPT_DIR" {
			base = filepath.Join(root, "ci")
		}
		args = append(args, "-f", filepath.Join(base, m[2]))
	}
	args = append(args, "--profile", "auth", "config", "--format", "json")
	trackRepoHere(t)
	cmd := exec.Command("docker", args...)
	cmd.Env = append(os.Environ(), "BUGSINK_SECRET_KEY=x", "POSTGRES_PASSWORD=x", "AUTH_RUNTIME_DATABASE_PASSWORD=x", "AUTH_SESSION_SUCCESSOR_KEY=x", "AUTH_PROOF_SMTP_PORT=2525")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("docker compose config failed: %v", err)
	}
	var cfg struct {
		Services map[string]struct {
			ContainerName string `json:"container_name"`
			Ports         []struct {
				Published string `json:"published"`
			} `json:"ports"`
			Networks    map[string]json.RawMessage `json:"networks"`
			DependsOn   map[string]json.RawMessage `json:"depends_on"`
			Environment map[string]*string         `json:"environment"`
		} `json:"services"`
	}
	if err := json.Unmarshal(out, &cfg); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var walk func(string)
	walk = func(name string) {
		if seen[name] {
			return
		}
		seen[name] = true
		svc, ok := cfg.Services[name]
		if !ok {
			t.Fatalf("the proof's compose config has no %s service", name)
		}
		if svc.ContainerName != "" {
			t.Errorf("%s keeps the fixed container_name %q, which is host-global", name, svc.ContainerName)
		}
		for _, p := range svc.Ports {
			if p.Published != "" {
				t.Errorf("%s publishes the fixed host port %s", name, p.Published)
			}
		}
		if _, ok := svc.Networks["planes"]; ok {
			t.Errorf("%s joins the planes network, whose subnet is fixed and host-global", name)
		}
		for dep := range svc.DependsOn {
			walk(dep)
		}
	}
	walk("go-api")
	walk("auth-service")
	if cfg.Services["auth-service"].Environment["AUTH_SESSION_SUCCESSOR_KEY"] == nil {
		t.Error("auth-service has no AUTH_SESSION_SUCCESSOR_KEY, so its session routes are not mounted")
	}
	if _, ok := cfg.Services["go-api"].Networks["auth_plane"]; !ok {
		t.Error("go-api is not on auth_plane, so the proxy cannot reach auth-service")
	}
	// The proof mounts the login, a rate-limited route: without the shared store the service refuses to start.
	if cfg.Services["auth-service"].Environment["AUTH_VALKEY_URI"] == nil {
		t.Error("auth-service has no AUTH_VALKEY_URI, so it refuses to start with the login mounted")
	}
	if _, ok := cfg.Services["valkey"].Networks["auth_plane"]; !ok {
		t.Error("valkey is not on auth_plane, so auth-service cannot reach its rate-limit store")
	}
	if _, ok := cfg.Services["auth-service"].DependsOn["valkey"]; !ok {
		t.Error("auth-service does not wait for valkey")
	}
}

// The proxy flags are ON only inside the proof's own override; the default stack and the chart
// keep them OFF (chris: login does not switch to the control plane until social login works).
// CHAOS-13107: compose.yml turns production's set on (sessions, local login, credentials and social: the
// local stack signs users in through auth-service, as production does); OIDC and SAML stay off there.
// proxyFlagOn matches any AUTH_PROXY_* switch set on, so a new aggregate (AUTH_PROXY_OAUTH) is off unless a venue
// names it below.
var proxyFlagOn = regexp.MustCompile(`(?im)^\s*AUTH_PROXY_([A-Z_]+)\s*[:=]\s*["']?(true|1|on)\b`)

// composeProxyFlagsOn are the switches compose.yml turns on: production's set.
var composeProxyFlagsOn = map[string]bool{"SESSIONS": true, "LOCAL_LOGIN": true, "CREDENTIALS": true, "SOCIAL": true}

// proxyFlagOnProblems names each auth proxy switch the venue file rel turns on that it must keep off: in compose.yml
// any but production's set, elsewhere every one.
func proxyFlagOnProblems(rel string, raw []byte) []string {
	var problems []string
	for _, m := range proxyFlagOn.FindAllSubmatch(raw, -1) {
		if rel == "compose.yml" && composeProxyFlagsOn[string(m[1])] {
			continue
		}
		problems = append(problems, rel+" turns an auth proxy flag on: "+strings.TrimSpace(string(m[0])))
	}
	return problems
}

func TestAuthProxyFlagsAreOffOutsideTheProofOverrides(t *testing.T) {
	root := authProofRoot(t)
	for _, rel := range []string{"compose.yml", "ci/auth_compose_proof.override.yml", "deploy/helm/dev-health/values.yaml"} {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatal(err)
		}
		for _, problem := range proxyFlagOnProblems(rel, raw) {
			t.Error(problem)
		}
	}
	over, err := os.ReadFile(filepath.Join(root, "ci", "auth_webproof_compose.override.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if !proxyFlagOn.Match(over) {
		t.Error("the proof override does not turn the proxy flags on, so the proof would not exercise the proxy")
	}
	for _, m := range proxyFlagOn.FindAllSubmatch(over, -1) {
		if string(m[1]) == "OAUTH" {
			t.Errorf("the proof override turns AUTH_PROXY_OAUTH on: %q", strings.TrimSpace(string(m[0])))
		}
	}
}

// AUTH_PROXY_OAUTH stays dark in every venue: a planted on line is refused in compose.yml and in the other venue files,
// while compose.yml keeps production's four on.
func TestAuthProxyFlagCheckRefusesAPlantedOAuthFlag(t *testing.T) {
	for _, rel := range []string{"compose.yml", "ci/auth_compose_proof.override.yml", "deploy/helm/dev-health/values.yaml"} {
		for _, line := range []string{`      AUTH_PROXY_OAUTH: "true"`, "AUTH_PROXY_OAUTH=1"} {
			if len(proxyFlagOnProblems(rel, []byte("services:\n"+line+"\n"))) == 0 {
				t.Errorf("%s: %q is not refused", rel, line)
			}
		}
	}
	production := "      AUTH_PROXY_SESSIONS: \"true\"\n      AUTH_PROXY_LOCAL_LOGIN: \"true\"\n      AUTH_PROXY_CREDENTIALS: \"true\"\n" +
		"      AUTH_PROXY_SOCIAL: \"true\"\n"
	if problems := proxyFlagOnProblems("compose.yml", []byte(production)); len(problems) != 0 {
		t.Errorf("compose.yml's production set is refused: %v", problems)
	}
}

func TestAuthWebProxyProofJobIsWired(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(authProofRoot(t), ".github", "workflows", "go.yml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	start := strings.Index(text, "\n  go-auth-web-proxy-proof:")
	if start < 0 {
		t.Fatal("go-auth-web-proxy-proof job not found in go.yml")
	}
	job := text[start+1:]
	if end := regexp.MustCompile(`\n  [a-z0-9-]+:\n`).FindStringIndex(job[2:]); end != nil {
		job = job[:end[0]+2]
	}
	for _, want := range []string{"--name postgres", "bash ci/check_auth_web_proxy_compose.sh", "full-chaos/dev-health-web", "AUTH_PROOF_WEB_DIR"} {
		if !strings.Contains(job, want) {
			t.Errorf("go-auth-web-proxy-proof does not contain %q", want)
		}
	}
}

// The proof signs go-api in to auth-service's session issue route with go-api's workload token: the bootstrap
// credential and the api principal come before go-api and auth-service start, and no service credential is made, stored
// or handed to go-api (the retiredcredentialnames census keeps the retired session issuer credential's names out of both files).
func TestAuthWebProxyProofSignsInWithTheWorkloadToken(t *testing.T) {
	root := authProofRoot(t)
	script, err := os.ReadFile(filepath.Join(root, "ci", "check_auth_web_proxy_compose.sh"))
	if err != nil {
		t.Fatal(err)
	}
	over, err := os.ReadFile(filepath.Join(root, "ci", "auth_webproof_compose.override.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"the proof script": string(script), "the proof override": string(over)} {
		for _, banned := range []string{"internal_service_credentials"} {
			if strings.Contains(text, banned) {
				t.Errorf("%s still carries %q", name, banned)
			}
		}
	}
	call := strings.Index(string(script), "auth_workload_session_issue compose")
	up := strings.Index(string(script), "--profile auth up ")
	if call < 0 || up < 0 || call > up {
		t.Errorf("want auth_workload_session_issue (%d) before the first compose up (%d)", call, up)
	}
	if !regexp.MustCompile(`(?m)^\s*AUTH_SESSION_ISSUE_CREDENTIAL:\s*\$\{AUTH_SESSION_ISSUE_CREDENTIAL`).Match(over) {
		t.Error("the proof override does not hand go-api AUTH_SESSION_ISSUE_CREDENTIAL")
	}
}
