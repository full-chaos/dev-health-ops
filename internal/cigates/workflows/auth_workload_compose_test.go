package workflows_test

import (
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

// Compose delivers the workload bootstrap credential through a restricted file: the one-shots that seed the registry
// and write the file, a named volume the file lives in, auth-service with the bootstrap switch off by default, and
// go-api reading the file from a read-only mount. No docker runs here.

type composeFile struct {
	Services map[string]composeService `yaml:"services"`
	Volumes  map[string]any            `yaml:"volumes"`
}

type composeService struct {
	Profiles    []string       `yaml:"profiles"`
	NetworkMode string         `yaml:"network_mode"`
	ReadOnly    bool           `yaml:"read_only"`
	User        string         `yaml:"user"`
	CapDrop     []string       `yaml:"cap_drop"`
	CapAdd      []string       `yaml:"cap_add"`
	SecurityOpt []string       `yaml:"security_opt"`
	Entrypoint  []string       `yaml:"entrypoint"`
	Command     []string       `yaml:"command"`
	Environment map[string]any `yaml:"environment"`
	Volumes     []any          `yaml:"volumes"`
	DependsOn   map[string]struct {
		Condition string `yaml:"condition"`
	} `yaml:"depends_on"`
}

func readComposeFile(t *testing.T, rel string) composeFile {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), filepath.FromSlash(rel)))
	if err != nil {
		t.Fatal(err)
	}
	var out composeFile
	if err := yaml.Unmarshal(raw, &out); err != nil {
		t.Fatalf("%s: %v", rel, err)
	}
	return out
}

func envString(t *testing.T, svc composeService, name string) (string, bool) {
	t.Helper()
	v, ok := svc.Environment[name]
	if !ok {
		return "", false
	}
	s, isString := v.(string)
	if !isString {
		t.Fatalf("%s is %T, want a string", name, v)
	}
	return s, true
}

// volumeMount reads a service volume entry in the long form.
func volumeMount(entry any) (source, target string, readOnly bool) {
	m, _ := entry.(map[string]any)
	source, _ = m["source"].(string)
	target, _ = m["target"].(string)
	readOnly, _ = m["read_only"].(bool)
	return
}

const workloadVolumeCommand = `for d in /run/workload /run/workload-subject; do [ "$$(stat -c %u:%a $$d)" = 65532:700 ] || { chmod 0700 $$d && chown 65532:65532 $$d; }; done`

func TestComposeWorkloadBootstrapOneShots(t *testing.T) {
	c := readComposeFile(t, "compose.yml")
	want := map[string][]string{
		"auth-workload-volume":    nil,
		"auth-workload-seed":      {"workloads", "seed", "-apply"},
		"auth-workload-bootstrap": {"workloads", "bootstrap-create", "-workload", "api", "-out", "/run/workload/api.bootstrap", "-if-absent", "-apply"},
		"auth-workload-subject":   {"workloads", "subject", "-workload", "api", "-out", "/run/workload-subject/api.subject", "-apply"},
	}
	for name, command := range want {
		svc, ok := c.Services[name]
		if !ok {
			t.Errorf("compose.yml has no service %s", name)
			continue
		}
		if len(svc.Profiles) != 0 {
			t.Errorf("%s profiles = %v, want none: go-api and auth-service depend on the one-shots, and compose refuses a dependency in an inactive profile", name, svc.Profiles)
		}
		if !svc.ReadOnly || !reflect.DeepEqual(svc.CapDrop, []string{"ALL"}) || !reflect.DeepEqual(svc.SecurityOpt, []string{"no-new-privileges:true"}) {
			t.Errorf("%s is not hardened (read_only %v, cap_drop %v, security_opt %v)", name, svc.ReadOnly, svc.CapDrop, svc.SecurityOpt)
		}
		if command != nil && !reflect.DeepEqual(svc.Command, command) {
			t.Errorf("%s command = %v, want %v: the credential goes to a file, never argv", name, svc.Command, command)
		}
		for key := range svc.Environment {
			if regexp.MustCompile(`(?i)bootstrap|secret|token|password`).MatchString(key) && name != "auth-workload-seed" && name != "auth-workload-bootstrap" && name != "auth-workload-subject" {
				t.Errorf("%s env %s looks like a credential", name, key)
			}
		}
	}
	vol := c.Services["auth-workload-volume"]
	if vol.NetworkMode != "none" || vol.User != "0:0" || !reflect.DeepEqual(vol.CapAdd, []string{"CHOWN"}) {
		t.Errorf("auth-workload-volume: network_mode %q user %q cap_add %v, want none, 0:0, [CHOWN]", vol.NetworkMode, vol.User, vol.CapAdd)
	}
	if got := strings.Join(vol.Command, " "); got != workloadVolumeCommand {
		t.Errorf("auth-workload-volume command = %q, want %q: the directory must be 0700 and owned by uid 65532, and a second run must change nothing", got, workloadVolumeCommand)
	}
	for _, name := range []string{"auth-workload-seed", "auth-workload-bootstrap", "auth-workload-subject"} {
		if user := c.Services[name].User; user != "65532:65532" {
			t.Errorf("%s runs as %q, want 65532:65532", name, user)
		}
	}
	deps := func(name string) map[string]string {
		out := map[string]string{}
		for k, v := range c.Services[name].DependsOn {
			out[k] = v.Condition
		}
		return out
	}
	if got, want := deps("auth-workload-seed"), map[string]string{"auth-grants": "service_completed_successfully"}; !reflect.DeepEqual(got, want) {
		t.Errorf("auth-workload-seed depends_on = %v, want %v", got, want)
	}
	if got, want := deps("auth-workload-bootstrap"), map[string]string{"auth-workload-volume": "service_completed_successfully", "auth-workload-seed": "service_completed_successfully"}; !reflect.DeepEqual(got, want) {
		t.Errorf("auth-workload-bootstrap depends_on = %v, want %v", got, want)
	}
	if got, want := deps("auth-workload-subject"), deps("auth-workload-bootstrap"); !reflect.DeepEqual(got, want) {
		t.Errorf("auth-workload-subject depends_on = %v, want %v", got, want)
	}
	for _, v := range []string{"workload_bootstrap", "workload_subject"} {
		if _, ok := c.Volumes[v]; !ok {
			t.Errorf("compose.yml declares no volume %s", v)
		}
	}
	mounted := map[string][]string{
		"auth-workload-volume":    {"workload_bootstrap:/run/workload", "workload_subject:/run/workload-subject"},
		"auth-workload-bootstrap": {"workload_bootstrap:/run/workload"},
		"auth-workload-subject":   {"workload_subject:/run/workload-subject"},
	}
	for name, want := range mounted {
		var got []string
		for _, e := range c.Services[name].Volumes {
			if s, ok := e.(string); ok {
				got = append(got, s)
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s volumes = %v, want %v", name, got, want)
		}
	}
	// Every `up` runs the one-shots again, so each must be safe to run again: bootstrap-create skips a live workload
	// (-if-absent) and the subject file is replaced with the same id. Only go-api and auth-service depend on them.
	allowed := map[string]string{"auth-workload-bootstrap": "go-api", "auth-workload-subject": "auth-service", "auth-workload-volume": "", "auth-workload-seed": ""}
	for name, svc := range c.Services {
		for dep := range svc.DependsOn {
			if !strings.HasPrefix(dep, "auth-workload-") {
				continue
			}
			if owner, ok := allowed[dep]; ok && (owner == name || strings.HasPrefix(name, "auth-workload-")) {
				continue
			}
			t.Errorf("%s depends on %s: only go-api (bootstrap) and auth-service (subject) may", name, dep)
		}
	}
	if c.Services["go-api"].DependsOn["auth-workload-bootstrap"].Condition != "service_completed_successfully" {
		t.Error("go-api does not wait for auth-workload-bootstrap to complete: it would start without its credential file")
	}
	if c.Services["auth-service"].DependsOn["auth-workload-subject"].Condition != "service_completed_successfully" {
		t.Error("auth-service does not wait for auth-workload-subject to complete: it would start without its session issue subject")
	}
}

// auth-service never mounts the credential file (it keeps only a hash); go-api reads it from a read-only mount, and
// the path it is told is the path the one-shot writes.
func TestComposeWorkloadBootstrapMounts(t *testing.T) {
	c := readComposeFile(t, "compose.yml")
	for _, e := range c.Services["auth-service"].Volumes {
		if source, _, _ := volumeMount(e); source == "workload_bootstrap" {
			t.Error("auth-service mounts workload_bootstrap")
		}
	}
	mounts := 0
	var target string
	for _, e := range c.Services["go-api"].Volumes {
		source, tgt, ro := volumeMount(e)
		if source != "workload_bootstrap" {
			continue
		}
		mounts++
		target = tgt
		if !ro {
			t.Error("go-api mounts workload_bootstrap read-write")
		}
	}
	if mounts != 1 {
		t.Fatalf("go-api mounts workload_bootstrap %d times, want once", mounts)
	}
	file, _ := envString(t, c.Services["go-api"], "AUTH_WORKLOAD_BOOTSTRAP_FILE")
	cmd := c.Services["auth-workload-bootstrap"].Command
	out := ""
	for i, a := range cmd {
		if a == "-out" && i+1 < len(cmd) {
			out = cmd[i+1]
		}
	}
	if out == "" || file != out || path.Dir(file) != target {
		t.Errorf("go-api reads %q from the mount at %q, the one-shot writes %q: a path that differs leaves go-api unable to read the file, and it refuses to start", file, target, out)
	}
	issuerGo, _ := envString(t, c.Services["go-api"], "AUTH_WORKLOAD_ISSUER")
	issuerAuth, _ := envString(t, c.Services["auth-service"], "AUTH_TOKEN_ISSUER_URL")
	// CHAOS-13107: the local issuer (auth-issuer) is the default; an operator value still reaches both.
	const issuer = "${AUTH_TOKEN_ISSUER_URL:-https://auth.dev-health.internal:8443}"
	if issuerGo != issuer || issuerAuth != issuer {
		t.Errorf("issuer: go-api %q, auth-service %q; both must read %s: a token carries the issuer it was signed under", issuerGo, issuerAuth, issuer)
	}
	// go-api presents its workload token on the session issue call; the provisioning selector stays unset.
	if v, _ := envString(t, c.Services["go-api"], "AUTH_SESSION_ISSUE_CREDENTIAL"); v != "workload" {
		t.Errorf("go-api AUTH_SESSION_ISSUE_CREDENTIAL = %q, want workload", v)
	}
	if v, ok := envString(t, c.Services["go-api"], "AUTH_PROVISIONING_CREDENTIAL"); ok && v != "${AUTH_PROVISIONING_CREDENTIAL:-}" {
		t.Errorf("go-api AUTH_PROVISIONING_CREDENTIAL = %q, want blank by default", v)
	}
	// auth-service reads the principal id from the file the subject one-shot writes, read-only, and never also from a value.
	svc := c.Services["auth-service"]
	if _, both := envString(t, svc, "AUTH_SESSION_ISSUE_WORKLOAD_SUBJECT"); both {
		t.Error("auth-service sets AUTH_SESSION_ISSUE_WORKLOAD_SUBJECT beside its _FILE form: the two are mutually exclusive")
	}
	subjectFile, _ := envString(t, svc, "AUTH_SESSION_ISSUE_WORKLOAD_SUBJECT_FILE")
	subjectCmd := c.Services["auth-workload-subject"].Command
	subjectOut := ""
	for i, a := range subjectCmd {
		if a == "-out" && i+1 < len(subjectCmd) {
			subjectOut = subjectCmd[i+1]
		}
	}
	subjectMounts := 0
	for _, e := range svc.Volumes {
		source, tgt, ro := volumeMount(e)
		if source != "workload_subject" {
			continue
		}
		subjectMounts++
		if !ro || path.Dir(subjectFile) != tgt {
			t.Errorf("auth-service mounts workload_subject at %q (read_only %v), reads %q", tgt, ro, subjectFile)
		}
	}
	if subjectMounts != 1 || subjectFile == "" || subjectFile != subjectOut {
		t.Errorf("auth-service reads %q from %d mount(s) of workload_subject, the one-shot writes %q", subjectFile, subjectMounts, subjectOut)
	}
	for _, name := range []string{"go-api", "query-api"} {
		for _, e := range c.Services[name].Volumes {
			if source, _, _ := volumeMount(e); source == "workload_subject" {
				t.Errorf("%s mounts workload_subject: only auth-service reads the subject", name)
			}
		}
	}
}

var composeDefault = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*):?-([^}]*)\}`)

// expandDefaults resolves ${VAR:-default} and ${VAR-default} to the default, as compose does with the variable unset.
func expandDefaults(s string, set map[string]string) string {
	return composeDefault.ReplaceAllStringFunc(s, func(m string) string {
		sub := composeDefault.FindStringSubmatch(m)
		if v, ok := set[sub[1]]; ok {
			return v
		}
		return sub[2]
	})
}

func authServiceLoad(t *testing.T, set map[string]string) error {
	t.Helper()
	c := readComposeFile(t, "compose.yml")
	env := map[string]string{}
	for k, v := range c.Services["auth-service"].Environment {
		if s, ok := v.(string); ok {
			env[k] = expandDefaults(s, set)
		}
	}
	// The one-shot writes the subject file on the first `up`: stand in for it with a file of the same form.
	if _, ok := env["AUTH_SESSION_ISSUE_WORKLOAD_SUBJECT_FILE"]; ok {
		file := filepath.Join(t.TempDir(), "api.subject")
		if err := os.WriteFile(file, []byte("prn_AAAAAAAAAAAAAAAAAAAAAA"), 0o600); err != nil {
			t.Fatal(err)
		}
		env["AUTH_SESSION_ISSUE_WORKLOAD_SUBJECT_FILE"] = file
	}
	_, err := authconfig.Load(authconfig.Spec{LookupEnv: func(name string) (string, bool) { v, ok := env[name]; return v, ok }})
	return err
}

// With nothing set auth-service's compose environment loads and the bootstrap switch is on: go-api signs in with its
// workload token. The issuer has a compose default (the eddsa class needs one), so the switch loads with the default
// issuer and with an operator's issuer; a blank issuer is no longer a compose value (${VAR:-default} turns blank into
// the default).
func TestComposeWorkloadBootstrapIsOnByDefault(t *testing.T) {
	c := readComposeFile(t, "compose.yml")
	if v, _ := envString(t, c.Services["auth-service"], "AUTH_WORKLOAD_BOOTSTRAP"); expandDefaults(v, nil) != "true" {
		t.Errorf("auth-service AUTH_WORKLOAD_BOOTSTRAP resolves to %q by default, want true", expandDefaults(v, nil))
	}
	if err := authServiceLoad(t, nil); err != nil {
		t.Fatalf("auth-service's default compose environment is refused: %v", err)
	}
	if err := authServiceLoad(t, map[string]string{"AUTH_WORKLOAD_BOOTSTRAP": "true"}); err != nil {
		t.Fatalf("the bootstrap switch with the default issuer is refused: %v", err)
	}
	if err := authServiceLoad(t, map[string]string{"AUTH_WORKLOAD_BOOTSTRAP": "true", "AUTH_TOKEN_ISSUER_URL": "https://auth.example.test"}); err != nil {
		t.Fatalf("the bootstrap switch with an issuer is refused: %v", err)
	}
}

// The proof override keeps only the proof; the wiring lives in compose.yml.
func TestWorkloadOverrideKeepsOnlyTheProof(t *testing.T) {
	o := readComposeFile(t, "ci/auth_session_issue_workload.override.yml")
	for _, name := range []string{"auth-workload-volume", "auth-workload-seed", "auth-workload-bootstrap", "auth-workload-subject"} {
		if _, ok := o.Services[name]; ok {
			t.Errorf("the override still defines %s, which compose.yml owns", name)
		}
	}
	if _, ok := o.Volumes["workload_bootstrap"]; ok {
		t.Error("the override still declares workload_bootstrap")
	}
	for _, name := range []string{"auth-workload-probe", "auth-service", "go-api"} {
		if _, ok := o.Services[name]; !ok {
			t.Errorf("the override lost %s", name)
		}
	}
	for _, name := range []string{"AUTH_WORKLOAD_BOOTSTRAP_FILE", "AUTH_WORKLOAD_ISSUER"} {
		if _, ok := o.Services["go-api"].Environment[name]; ok {
			t.Errorf("the override sets go-api %s: compose.yml owns it", name)
		}
	}
	if len(o.Services["go-api"].Volumes) != 0 {
		t.Error("the override mounts a volume into go-api: compose.yml owns the mount")
	}
	if v, ok := envString(t, o.Services["auth-service"], "AUTH_WORKLOAD_BOOTSTRAP"); !ok || v != "true" {
		t.Errorf("the override must switch the bootstrap on (got %q): it is the proof", v)
	}
}

// Compose starts auth-workload-volume again as a dependency of auth-workload-bootstrap, after the directory is owned
// by uid 65532 with mode 0700. The container has CAP_CHOWN and no CAP_FOWNER, so a chmod then fails with EPERM: the
// second run must see the state and change nothing.
func TestComposeWorkloadVolumeOneShotIsIdempotent(t *testing.T) {
	c := readComposeFile(t, "compose.yml")
	// compose turns $$ into $ before the container sees the command; so does this cell.
	script := strings.ReplaceAll(strings.Join(c.Services["auth-workload-volume"].Command, " "), "$$", "$")
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	state, calls := filepath.Join(dir, "state"), filepath.Join(dir, "calls")
	fakes := map[string]string{
		"stat":  "#!/bin/sh\ncat " + state + "\n",
		"chmod": "#!/bin/sh\necho chmod >> " + calls + "\n",
		"chown": "#!/bin/sh\necho chown >> " + calls + "\necho 65532:700 > " + state + "\n",
	}
	for name, body := range fakes {
		if err := writeExecFile(filepath.Join(bin, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(state, []byte("0:755\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(calls, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	run := func() string {
		cmd := exec.Command("/bin/sh", "-eu", "-c", script)
		cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin"}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("the one-shot failed: %v\n%s", err, out)
		}
		raw, err := os.ReadFile(calls)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	if got := run(); got != "chmod\nchown\n" {
		t.Fatalf("first run made %q, want chmod then chown", got)
	}
	if got := run(); got != "chmod\nchown\n" {
		t.Errorf("the second run changed the directory again: calls %q", got)
	}
}

// CHAOS-10867: AUTH_PROXY_ORG_PROVISIONING and AUTH_USERS_OWNED decide whether the River step revokes the api role's direct writes on
// memberships, org_invites and organizations, and go-api reads the same pair (readiness, the admin routes). The compose stack passes
// all three River-step services (go-api, migrate, go-river-migrate) the same values, by default and in the workload proof, where the provisioning switch is on.
func TestComposeGoAPIAndTheRiverStepCarryTheSameAuthTableSwitches(t *testing.T) {
	base := readComposeFile(t, "compose.yml")
	proof := readComposeFile(t, "ci/auth_session_issue_workload.override.yml")
	resolve := func(layers []composeFile, service, env string) string {
		value := ""
		for _, layer := range layers {
			if svc, ok := layer.Services[service]; ok {
				if v, set := envString(t, svc, env); set {
					value = expandDefaults(v, nil)
				}
			}
		}
		return value
	}
	for name, layers := range map[string][]composeFile{"compose.yml": {base}, "the workload proof": {base, proof}} {
		for _, env := range []string{"AUTH_PROXY_ORG_PROVISIONING", "AUTH_USERS_OWNED"} {
			goAPI := resolve(layers, "go-api", env)
			for _, service := range []string{"migrate", "go-river-migrate"} {
				if got := resolve(layers, service, env); goAPI == "" || got != goAPI {
					t.Errorf("%s: %s is %q on go-api and %q on %s, want one set value on all three", name, env, goAPI, got, service)
				}
			}
		}
	}
	for _, service := range []string{"go-api", "migrate", "go-river-migrate"} {
		if got := resolve([]composeFile{base, proof}, service, "AUTH_PROXY_ORG_PROVISIONING"); got != "true" {
			t.Errorf("the workload proof turns the provisioning switch on, and %s has %q", service, got)
		}
		if got := resolve([]composeFile{base}, service, "AUTH_PROXY_ORG_PROVISIONING"); got != "false" {
			t.Errorf("compose.yml's default provisioning switch on %s is %q, want false", service, got)
		}
	}
}
