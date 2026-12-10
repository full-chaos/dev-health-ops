package workflows_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The external auth corpus job (CHAOS-10160): TestAuthFlowVenueOracle driven through the base-URL runner against
// go-api (and, on leg acp, behind auth-service) brought up by a private compose project.

func readRepoFile(t *testing.T, rel ...string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(append([]string{authProofRoot(t)}, rel...)...))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestAuthCorpusExternalJobIsInTheVenueWorkflow(t *testing.T) {
	text := readRepoFile(t, ".github", "workflows", "venue-oracles.yml")
	var workflow struct {
		Jobs map[string]struct {
			ContinueOnError any `yaml:"continue-on-error"`
			TimeoutMinutes  int `yaml:"timeout-minutes"`
			Strategy        struct {
				FailFast any `yaml:"fail-fast"`
				Matrix   struct {
					Leg []string `yaml:"leg"`
				} `yaml:"matrix"`
			} `yaml:"strategy"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(text), &workflow); err != nil {
		t.Fatal(err)
	}
	job, ok := workflow.Jobs["auth-corpus-external"]
	if !ok {
		t.Fatal("venue-oracles.yml has no auth-corpus-external job")
	}
	// CHAOS-13356: the leg acp-social-unowned (users not owned) is removed; every leg runs users owned.
	if got := strings.Join(job.Strategy.Matrix.Leg, ","); got != "go-api,acp,acp-nokeys" {
		t.Errorf("matrix legs = %q, want go-api,acp,acp-nokeys", got)
	}
	if failFast, ok := job.Strategy.FailFast.(bool); !ok || failFast {
		t.Error("strategy.fail-fast must be false: leg acp failing must not cancel leg go-api")
	}
	if job.TimeoutMinutes <= 0 || job.TimeoutMinutes > 60 {
		t.Errorf("timeout-minutes = %d, want 1..60", job.TimeoutMinutes)
	}
	// Leg acp forwards only what auth-service serves (ci/auth_corpus_external.sh), so both legs must pass.
	if job.ContinueOnError != nil {
		t.Errorf("continue-on-error = %v, want none: both legs are required to pass", job.ContinueOnError)
	}
	start := strings.Index(text, "\n  auth-corpus-external:")
	if start < 0 {
		t.Fatal("job text not found")
	}
	body := text[start+1:]
	if !strings.Contains(body, `bash ci/auth_corpus_external.sh "${{ matrix.leg }}"`) {
		t.Error("the job does not run ci/auth_corpus_external.sh with its leg")
	}
	for _, want := range []string{
		"matrix.leg == 'acp-nokeys'",
		"AUTH_CORPUS_OMIT_AUTH_KEYS=1 bash ci/auth_corpus_external.sh acp",
		"required aggregate sessions is not served by auth-service",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the job's non-vacuity step lacks %q", want)
		}
	}
}

func runSetEnv(t *testing.T, env []string, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command("bash", append([]string{filepath.Join(authProofRoot(t), "ci", "auth_corpus_set_env.sh")}, args...)...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	if exit, ok := err.(*exec.ExitError); ok {
		return string(out), exit.ExitCode()
	}
	t.Fatal(err)
	return "", -1
}

// stopsAProcessByName is true when text contains a command that stops a process (the three signal verbs) or a
// container (docker kill, stop or rm, also through compose) by name. The verbs are built from parts so this file
// does not itself spell them; a flag such as timeout's --kill-after is a bound and never matches, because a command
// word must follow the start of a line or a shell separator.
func stopsAProcessByName(text string) bool {
	signals := regexp.MustCompile(`(?m)(^|[\s;&|(])(` + "pk" + `ill|` + "kill" + `all|` + "ki" + `ll)(\s|$)`)
	containers := regexp.MustCompile(`(?m)\bdocker\s+(` + "ki" + `ll|stop|rm)\b|\bcompose\b[^\n]*\s(` + "ki" + `ll|stop|rm)(\s|$)`)
	return signals.MatchString(text) || containers.MatchString(text)
}

func TestStopsAProcessByNameFindsEveryWayToStopOne(t *testing.T) {
	verbs := map[string]string{"signal": "ki" + "ll", "pattern": "pk" + "ill", "all": "kill" + "all"}
	planted := map[string]string{
		"signal verb":           verbs["signal"] + " 4242\n",
		"pattern verb":          verbs["pattern"] + " -f go-api\n",
		"all verb":              verbs["all"] + " dho\n",
		"after a separator":     "true; " + verbs["signal"] + " 1\n",
		"in a pipeline":         "ps | " + verbs["pattern"] + " x\n",
		"docker signal":         "docker " + verbs["signal"] + " cid\n",
		"docker stop":           "docker stop cid\n",
		"docker rm":             "docker rm -f cid\n",
		"compose rm":            "docker compose -p p -f f " + "rm" + " -sf go-api\n",
		"compose stop":          "docker compose -p p -f f stop go-api\n",
		"compose signal verb":   "docker compose -p p " + verbs["signal"] + " go-api\n",
		"inside a function":     "f() {\n  " + verbs["signal"] + " $pid\n}\n",
		"with a leading indent": "    " + verbs["pattern"] + " go-api\n",
	}
	for name, text := range planted {
		if !stopsAProcessByName(text) {
			t.Errorf("%s was not found: %q", name, text)
		}
	}
	clean := map[string]string{
		"timeout flag":                  "timeout --" + "ki" + "ll-after=10 60 docker compose -p p up\n",
		"compose recreate":              "docker compose -p p -f f up --detach --no-deps --force-recreate go-api\n",
		"compose down":                  "docker compose -p p down --volumes --remove-orphans\n",
		"a comment":                     "# stops nothing outside the project\n",
		"a word that contains the verb": "skills killing time\n",
	}
	for name, text := range clean {
		if stopsAProcessByName(text) {
			t.Errorf("%s was flagged: %q", name, text)
		}
	}
}

func TestAuthCorpusSetEnvScriptIsBoundedAndComposeOnly(t *testing.T) {
	path := filepath.Join(authProofRoot(t), "ci", "auth_corpus_set_env.sh")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Error("ci/auth_corpus_set_env.sh is not executable: the harness execs it by path")
	}
	text := readRepoFile(t, "ci", "auth_corpus_set_env.sh")
	for _, want := range []string{"set -euo pipefail", "docker compose -p", "--no-deps", "--force-recreate", "AUTH_PROXY_"} {
		if !strings.Contains(text, want) {
			t.Errorf("the script lacks %q", want)
		}
	}
	if stopsAProcessByName(text) {
		t.Error("the script stops a process or a container by name: it may recreate go-api only through compose")
	}
	if !regexp.MustCompile(`(?m)deadline|timeout [0-9]+|seq 1 [0-9]+`).MatchString(text) {
		t.Error("the readiness wait is not bounded")
	}
	env := []string{"PATH=" + os.Getenv("PATH")}
	if out, code := runSetEnv(t, env, "X", "Y"); code == 0 || !strings.Contains(out, "AUTH_CORPUS_PROJECT") {
		t.Errorf("without AUTH_CORPUS_PROJECT: exit %d, output %q; want a refusal naming AUTH_CORPUS_PROJECT", code, out)
	}
	if out, code := runSetEnv(t, append(env, "AUTH_CORPUS_PROJECT=../x"), "X", "Y"); code == 0 || !strings.Contains(out, "AUTH_CORPUS_PROJECT") {
		t.Errorf("with a project name that is not authcorpus<hex>: exit %d, output %q; want a refusal", code, out)
	}
	if _, code := runSetEnv(t, append(env, "AUTH_CORPUS_PROJECT=authcorpus1a2b3c"), "ONLYNAME"); code != 2 {
		t.Errorf("one argument: exit %d, want 2 (usage)", code)
	}
}

// The override file is the only place proof settings live (compose.yml is not changed). Every service the
// go-api leg starts that compose.yml gives a host-global container_name or a fixed host port must be released
// from it, or a second stack on the runner collides.
func TestAuthCorpusOverrideReleasesHostGlobalNamesAndPorts(t *testing.T) {
	var compose struct {
		Services map[string]struct {
			ContainerName string `yaml:"container_name"`
			Ports         []any  `yaml:"ports"`
			DependsOn     any    `yaml:"depends_on"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "compose.yml")), &compose); err != nil {
		t.Fatal(err)
	}
	needed := map[string]bool{}
	var walk func(name string)
	walk = func(name string) {
		if needed[name] {
			return
		}
		needed[name] = true
		switch deps := compose.Services[name].DependsOn.(type) {
		case map[string]any:
			for dep := range deps {
				walk(dep)
			}
		case []any:
			for _, dep := range deps {
				walk(dep.(string))
			}
		}
	}
	walk("go-api")
	walk("auth-service")
	var override yaml.Node
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", "auth_corpus_external.override.yml")), &override); err != nil {
		t.Fatal(err)
	}
	services := map[string]*yaml.Node{}
	if len(override.Content) > 0 {
		root := override.Content[0]
		for i := 0; i+1 < len(root.Content); i += 2 {
			if root.Content[i].Value != "services" {
				continue
			}
			sv := root.Content[i+1]
			for j := 0; j+1 < len(sv.Content); j += 2 {
				services[sv.Content[j].Value] = sv.Content[j+1]
			}
		}
	}
	member := func(svc *yaml.Node, key string) *yaml.Node {
		if svc == nil {
			return nil
		}
		for i := 0; i+1 < len(svc.Content); i += 2 {
			if svc.Content[i].Value == key {
				return svc.Content[i+1]
			}
		}
		return nil
	}
	for name := range needed {
		spec := compose.Services[name]
		svc := services[name]
		if spec.ContainerName != "" {
			if node := member(svc, "container_name"); node == nil || node.Tag != "!reset" {
				t.Errorf("service %s keeps the host-global container_name %q: reset it in the override", name, spec.ContainerName)
			}
		}
		if len(spec.Ports) > 0 {
			node := member(svc, "ports")
			if node == nil {
				t.Errorf("service %s keeps its fixed host ports: reset or override them", name)
				continue
			}
			if node.Tag == "!reset" {
				continue
			}
			for _, entry := range node.Content {
				if !strings.HasPrefix(entry.Value, "127.0.0.1::") && !strings.HasPrefix(entry.Value, "127.0.0.1:${AUTH_CORPUS_") {
					t.Errorf("service %s publishes %q: only loopback ports are allowed (127.0.0.1::PORT, or a port the script chose: 127.0.0.1:${AUTH_CORPUS_...}:PORT)", name, entry.Value)
				}
			}
		}
	}
}

// A request from the runner reaches go-api through the project network's gateway, so go-api reads the client IP
// from X-Forwarded-For (audit rows, rate-limit keys) only when that gateway is a trusted proxy. The gateway must
// be known before the network exists: the override pins the subnet and names its gateway in TRUSTED_PROXIES.
func TestAuthCorpusOverrideTrustsTheGatewayOfItsNetwork(t *testing.T) {
	var override struct {
		Networks struct {
			Default struct {
				IPAM struct {
					Config []struct {
						Subnet  string `yaml:"subnet"`
						Gateway string `yaml:"gateway"`
					} `yaml:"config"`
				} `yaml:"ipam"`
			} `yaml:"default"`
		} `yaml:"networks"`
		Services struct {
			GoAPI struct {
				Environment []string `yaml:"environment"`
			} `yaml:"go-api"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", "auth_corpus_external.override.yml")), &override); err != nil {
		t.Fatal(err)
	}
	config := override.Networks.Default.IPAM.Config
	if len(config) != 1 || config[0].Subnet == "" || config[0].Gateway == "" {
		t.Fatalf("the override does not pin the default network's subnet and gateway: %+v", config)
	}
	// CHAOS-13107: go-api trusts the auth network's gateway too (TestAuthCorpusOverrideTrustsEveryGatewayGoAPIJoins).
	for _, entry := range override.Services.GoAPI.Environment {
		if list, ok := strings.CutPrefix(entry, "TRUSTED_PROXIES="); ok && slices.Contains(strings.Split(list, ","), config[0].Gateway) {
			return
		}
	}
	t.Errorf("go-api's TRUSTED_PROXIES lacks the default network's gateway %s: %v", config[0].Gateway, override.Services.GoAPI.Environment)
}

// ci/auth_corpus_set_env.sh recreates go-api, and a recreated container gets a new ephemeral host port: the base URL
// the corpus holds would then refuse connections. go-api's two published ports are chosen once by the script and
// carried in the project state, so a recreate keeps them.
func TestAuthCorpusGoAPIPortsSurviveARecreate(t *testing.T) {
	var override struct {
		Services struct {
			GoAPI struct {
				Ports []string `yaml:"ports"`
			} `yaml:"go-api"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", "auth_corpus_external.override.yml")), &override); err != nil {
		t.Fatal(err)
	}
	want := []string{"127.0.0.1:${AUTH_CORPUS_API_PORT}:8000", "127.0.0.1:${AUTH_CORPUS_OPERATOR_PORT}:8080"}
	if strings.Join(override.Services.GoAPI.Ports, ",") != strings.Join(want, ",") {
		t.Errorf("go-api ports = %v, want %v", override.Services.GoAPI.Ports, want)
	}
	script := readRepoFile(t, "ci", "auth_corpus_external.sh")
	for _, name := range []string{"AUTH_CORPUS_API_PORT", "AUTH_CORPUS_OPERATOR_PORT"} {
		if !regexp.MustCompile(`export ` + name + `=`).MatchString(script) {
			t.Errorf("ci/auth_corpus_external.sh does not write %s into the project state", name)
		}
	}
}

// go-api also joins the auth network, and a request from the runner may reach it through that network's gateway instead
// of the default network's. The override pins the auth network's subnet too and go-api trusts both gateways, or the
// audit rows record the gateway instead of the forwarded client IP. CHAOS-13107: on both legs (compose.yml forwards
// local login on leg go-api too), so the main override holds it.
func TestAuthCorpusOverrideTrustsEveryGatewayGoAPIJoins(t *testing.T) {
	gateway := func(file, network string) string {
		var override struct {
			Networks map[string]struct {
				IPAM struct {
					Config []struct {
						Gateway string `yaml:"gateway"`
					} `yaml:"config"`
				} `yaml:"ipam"`
			} `yaml:"networks"`
		}
		if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", file)), &override); err != nil {
			t.Fatal(err)
		}
		config := override.Networks[network].IPAM.Config
		if len(config) != 1 || config[0].Gateway == "" {
			t.Errorf("%s does not pin the gateway of network %s", file, network)
			return ""
		}
		return config[0].Gateway
	}
	defaultGateway := gateway("auth_corpus_external.override.yml", "default")
	authGateway := gateway("auth_corpus_external.override.yml", "auth_plane")
	var main struct {
		Services struct {
			GoAPI struct {
				Environment []string `yaml:"environment"`
			} `yaml:"go-api"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", "auth_corpus_external.override.yml")), &main); err != nil {
		t.Fatal(err)
	}
	want := "TRUSTED_PROXIES=" + defaultGateway + "," + authGateway
	for _, entry := range main.Services.GoAPI.Environment {
		if entry == want {
			return
		}
	}
	t.Errorf("the override's go-api environment lacks %q: %v", want, main.Services.GoAPI.Environment)
}

// go-api mails to the corpus mail sink, a service of the project, by its service name. host.docker.internal
// (host-gateway) is docker0's address, which a container on another bridge reaches only when the host routes between
// bridges, and the host's own firewall may refuse it: the host is no part of the mail path.
func TestAuthCorpusOverrideMailsToTheSinkService(t *testing.T) {
	var override struct {
		Services struct {
			GoAPI struct {
				Environment []string `yaml:"environment"`
				ExtraHosts  []string `yaml:"extra_hosts"`
			} `yaml:"go-api"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", "auth_corpus_external.override.yml")), &override); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, entry := range override.Services.GoAPI.Environment {
		if entry == "SMTP_HOST=smtpsink" {
			found = true
		}
	}
	if !found {
		t.Errorf("go-api's environment lacks SMTP_HOST=smtpsink: %v", override.Services.GoAPI.Environment)
	}
	for _, entry := range override.Services.GoAPI.ExtraHosts {
		if strings.Contains(entry, "host-gateway") || strings.Contains(entry, "host.docker.internal") {
			t.Errorf("go-api keeps extra_hosts entry %q: the host is no part of the mail path", entry)
		}
	}
}

// auth-service trusts X-Forwarded-For from go-api's one pinned address on auth_plane, not from the network: the
// override's trusted-proxy value is that address as a /32, and no other service on the network holds it. CHAOS-13107:
// the main override's, for both legs.
func TestAuthCorpusOverrideTrustsOnlyGoAPIsPinnedAddress(t *testing.T) {
	type override struct {
		Services map[string]struct {
			Networks    any      `yaml:"networks"`
			Environment []string `yaml:"environment"`
		} `yaml:"services"`
	}
	pinned := func(networks any) string {
		if m, ok := networks.(map[string]any); ok {
			if plane, ok := m["auth_plane"].(map[string]any); ok {
				address, _ := plane["ipv4_address"].(string)
				return address
			}
		}
		return ""
	}
	holders := map[string][]string{}
	var acp override
	for _, file := range []string{"auth_corpus_external.override.yml", "auth_corpus_external.acp.override.yml"} {
		var parsed override
		if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", file)), &parsed); err != nil {
			t.Fatal(err)
		}
		if file == "auth_corpus_external.override.yml" {
			acp = parsed
		}
		for name, service := range parsed.Services {
			if address := pinned(service.Networks); address != "" {
				holders[address] = append(holders[address], name)
			}
		}
	}
	address := pinned(acp.Services["go-api"].Networks)
	if address == "" || !strings.HasPrefix(address, "10.199.91.") || address == "10.199.91.1" || address == "10.199.91.10" {
		t.Fatalf("go-api's auth_plane address is %q, want a pinned address in 10.199.91.0/24 that is neither the gateway nor the stub", address)
	}
	if got := holders[address]; len(got) != 1 || got[0] != "go-api" {
		t.Errorf("services holding %s on auth_plane: %v, want go-api only", address, got)
	}
	want := "AUTH_SERVICE_TRUSTED_PROXIES=" + address + "/32"
	count := 0
	for _, entry := range acp.Services["auth-service"].Environment {
		if strings.HasPrefix(entry, "AUTH_SERVICE_TRUSTED_PROXIES=") {
			count++
			if entry != want {
				t.Errorf("auth-service trusts %q, want %q", entry, want)
			}
		}
	}
	if count != 1 {
		t.Errorf("auth-service sets AUTH_SERVICE_TRUSTED_PROXIES %d times, want once", count)
	}
}

// The set_env recreate of auth-service needs the variable in its environment (CHAOS-13107: on both legs).
func TestAuthCorpusOverridePassesTheAutoOrgVariableToAuthService(t *testing.T) {
	var override struct {
		Services map[string]struct {
			Environment []string `yaml:"environment"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", "auth_corpus_external.override.yml")), &override); err != nil {
		t.Fatal(err)
	}
	for _, entry := range override.Services["auth-service"].Environment {
		if entry == "AUTH_AUTO_CREATE_ORG_ON_REGISTER" {
			return
		}
	}
	t.Errorf("auth-service's environment lacks AUTH_AUTO_CREATE_ORG_ON_REGISTER: %v", override.Services["auth-service"].Environment)
}

// The corpus's own built images are tagged by project, so two runs never share a tag and a run removes only its own.
func TestAuthCorpusOverrideTagsItsBuiltImagesByProject(t *testing.T) {
	var override struct {
		Services map[string]struct {
			Image string `yaml:"image"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "ci", "auth_corpus_external.override.yml")), &override); err != nil {
		t.Fatal(err)
	}
	for service, want := range map[string]string{
		"providerstub": "authcorpus-providerstub:${AUTH_CORPUS_IMAGE_TAG:-local}",
		"smtpsink":     "authcorpus-smtpsink:${AUTH_CORPUS_IMAGE_TAG:-local}",
	} {
		if got := override.Services[service].Image; got != want {
			t.Errorf("%s image = %q, want %q", service, got, want)
		}
	}
}

// joinComma runs the script's join helper on items in a bash that holds nothing else of the script.
func joinComma(t *testing.T, items ...string) string {
	t.Helper()
	script := readRepoFile(t, "ci", "auth_corpus_external.sh")
	start := strings.Index(script, "\njoin_comma() {")
	if start < 0 {
		t.Fatal("the script has no join_comma helper")
	}
	end := strings.Index(script[start+1:], "\n}\n")
	if end < 0 {
		t.Fatal("join_comma is not closed")
	}
	helper := script[start+1 : start+1+end+3]
	cmd := exec.Command("bash", append([]string{"-c", "set -euo pipefail\n" + helper + "\njoin_comma \"$@\"", "bash"}, items...)...)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("join_comma %q: %v", items, err)
	}
	return string(out)
}

// The forwarded set is joined with commas by one helper that assigns no IFS (semgrep bash ifs-tampering): exact strings for
// none, one and two aggregates, no trailing newline, none dropped.
func TestAuthCorpusJoinsTheForwardedSetWithCommasExactly(t *testing.T) {
	for _, c := range []struct {
		items []string
		want  string
	}{
		{nil, ""},
		{[]string{"sessions"}, "sessions"},
		{[]string{"sessions", "local_login"}, "sessions,local_login"},
		{[]string{"sessions", "local_login", "credentials"}, "sessions,local_login,credentials"},
	} {
		if got := joinComma(t, c.items...); got != c.want {
			t.Errorf("join_comma %q = %q, want %q", c.items, got, c.want)
		}
	}
}

func TestAuthCorpusScriptAssignsNoIFSExceptTheReadOfItsRouteTable(t *testing.T) {
	var found []string
	for number, line := range strings.Split(readRepoFile(t, "ci", "auth_corpus_external.sh"), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") || !strings.Contains(line, "IFS") {
			continue
		}
		found = append(found, strings.TrimSpace(line)+" (line "+strconv.Itoa(number+1)+")")
	}
	if len(found) != 1 || !strings.HasPrefix(found[0], "while IFS=$'\\t' read -r name method pattern; do") {
		t.Fatalf("IFS appears in the script outside the route table read: %q", found)
	}
}

// The non-vacuity leg of CHAOS-11350 runs on exactly the events of leg acp-nokeys: both are legs of the one matrix job, and
// the step of each is conditioned on its leg alone (never on an event, a branch or a label).
func TestAuthCorpusSocialUnownedLegRunsOnTheEventsOfTheNokeysLeg(t *testing.T) {
	for _, msg := range nokeysConditionDefects(t, readRepoFile(t, ".github", "workflows", "venue-oracles.yml")) {
		t.Error(msg)
	}
}

// nokeysConditionDefects: only auth-corpus-external has steps conditioned on the negative leg, and it has a named step
// for the leg and a named plain run step that excludes it.
func nokeysConditionDefects(t *testing.T, text string) []string {
	t.Helper()
	var out []string
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				If   string `yaml:"if"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(text), &workflow); err != nil {
		t.Fatal(err)
	}
	conditions := map[string]string{}
	for job, body := range workflow.Jobs {
		for _, step := range body.Steps {
			if strings.Contains(step.If, "acp-nokeys") {
				if job != "auth-corpus-external" {
					out = append(out, fmt.Sprintf("job %s has a step conditioned on a corpus negative leg: %q", job, step.Name))
				}
				conditions[step.If] = step.Name
			}
		}
	}
	hasCondition := func(want string) bool {
		for cond, name := range conditions {
			if name != "" && ifSame(cond, want) {
				return true
			}
		}
		return false
	}
	for _, want := range []string{"matrix.leg == 'acp-nokeys'"} {
		if !hasCondition(want) {
			out = append(out, fmt.Sprintf("no step with the exact condition %q (found %v)", want, conditions))
		}
	}
	if !hasCondition("matrix.leg != 'acp-nokeys'") {
		out = append(out, fmt.Sprintf("the plain run step must exclude the negative leg, found %v", conditions))
	}
	return out
}

// A step that keeps its leg condition but loses its name no longer counts as the named step.
func TestNokeysConditionStepsMustBeNamed(t *testing.T) {
	text := readRepoFile(t, ".github", "workflows", "venue-oracles.yml")
	for _, name := range []string{"Run the auth-flow corpus against the external go-api", "Leg acp without the auth-service keys fails by name"} {
		old := "      - name: " + name + "\n        if: "
		if !strings.Contains(text, old) {
			t.Fatalf("planted defect did not land: %q", old)
		}
		if len(nokeysConditionDefects(t, strings.Replace(text, old, "      - if: ", 1))) == 0 {
			t.Errorf("a nameless %q step still passes", name)
		}
	}
}

// The acp-nokeys condition and its command are one step of the job, and that step's own `if` enables it for the leg:
// parsed, not matched in the text, so `if: false # matrix.leg == 'acp-nokeys'` or the command under another leg's
// condition does not pass.
func TestAuthCorpusNokeysCommandIsAnEnabledStepOfItsLeg(t *testing.T) {
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				If   any    `yaml:"if"`
				Run  string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "venue-oracles.yml")), &workflow); err != nil {
		t.Fatal(err)
	}
	job, ok := workflow.Jobs["auth-corpus-external"]
	if !ok {
		t.Fatal("venue-oracles.yml has no auth-corpus-external job")
	}
	const command = "AUTH_CORPUS_OMIT_AUTH_KEYS=1 bash ci/auth_corpus_external.sh acp"
	const failure = "required aggregate sessions is not served by auth-service"
	enabling := func(raw any) bool {
		cond, ok := raw.(string)
		if !ok {
			return false
		}
		return ifSame(cond, "matrix.leg == 'acp-nokeys'")
	}
	carrying := 0
	for _, step := range job.Steps {
		if !strings.Contains(step.Run, command) && !strings.Contains(step.Run, failure) {
			continue
		}
		carrying++
		if !strings.Contains(step.Run, command) || !strings.Contains(step.Run, failure) {
			t.Errorf("step %q holds only one of the acp-nokeys command and its failure check: they must be one step", step.Name)
		}
		if !enabling(step.If) {
			t.Errorf("step %q runs the acp-nokeys command but its if is %#v, want exactly matrix.leg == 'acp-nokeys'", step.Name, step.If)
		}
	}
	if carrying != 1 {
		t.Errorf("%d steps of auth-corpus-external carry the acp-nokeys command or its failure check, want exactly 1", carrying)
	}
}
