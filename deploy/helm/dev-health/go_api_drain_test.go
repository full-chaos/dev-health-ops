package devhealth_test

import (
	"strings"
	"testing"
)

func goAPIPodSpec(t *testing.T, sets ...string) map[string]any {
	t.Helper()
	spec, _ := at(goAPIDeployment(t, sets...), "spec", "template", "spec").(map[string]any)
	if spec == nil {
		t.Fatal("no pod spec in the go-api Deployment")
	}
	return spec
}

func goAPIContainer(t *testing.T, spec map[string]any) map[string]any {
	t.Helper()
	containers, _ := spec["containers"].([]any)
	for _, container := range containers {
		if at(container, "name") == "go-api" {
			c, _ := container.(map[string]any)
			return c
		}
	}
	t.Fatal("no go-api container")
	return nil
}

func goAPIArgs(t *testing.T, spec map[string]any) []string {
	t.Helper()
	raw, _ := goAPIContainer(t, spec)["args"].([]any)
	args := make([]string, 0, len(raw))
	for _, arg := range raw {
		args = append(args, arg.(string))
	}
	return args
}

func renderGoAPIFails(t *testing.T, sets ...string) string {
	t.Helper()
	args := append([]string{"template", "go-api-drain", ".", "--set", "goApi.enabled=true"}, sets...)
	out, err := helmOutput(args...)
	if err == nil {
		t.Fatalf("render passed, want a refusal (%v)", sets)
	}
	return string(out)
}

// By default the old go-api pod keeps serving for preStopSeconds while the endpoint is removed
// (the dho image has no shell, so the native sleep action), and the grace period covers
// sleep + the shutdown timeout the chart passes + 5 s.
func TestGoAPIDrainsBeforeSigterm(t *testing.T) {
	t.Parallel()

	spec := goAPIPodSpec(t)
	if spec["terminationGracePeriodSeconds"] != 45 {
		t.Errorf("terminationGracePeriodSeconds = %v, want 45", spec["terminationGracePeriodSeconds"])
	}
	if seconds := at(goAPIContainer(t, spec), "lifecycle", "preStop", "sleep", "seconds"); seconds != 10 {
		t.Errorf("preStop sleep seconds = %v, want 10", seconds)
	}
	if exec := at(goAPIContainer(t, spec), "lifecycle", "preStop", "exec"); exec != nil {
		t.Errorf("preStop uses exec %v: the image has no shell", exec)
	}
	found := false
	for _, arg := range goAPIArgs(t, spec) {
		if arg == "--shutdown-timeout=30s" {
			found = true
		}
	}
	if !found {
		t.Errorf("args %v lack --shutdown-timeout=30s: the grace guard reads the value the chart passes", goAPIArgs(t, spec))
	}
}

func TestGoAPIDrainOffRendersNoHook(t *testing.T) {
	t.Parallel()

	spec := goAPIPodSpec(t, "--set", "goApi.drain.preStopSeconds=0")
	if lifecycle := goAPIContainer(t, spec)["lifecycle"]; lifecycle != nil {
		t.Errorf("preStopSeconds=0 rendered lifecycle %v", lifecycle)
	}
}

func TestGoAPIGraceMustCoverSleepShutdownAndFiveSeconds(t *testing.T) {
	t.Parallel()

	ok := goAPIPodSpec(t, "--set", "goApi.drain.preStopSeconds=15", "--set", "goApi.shutdownTimeout=40s", "--set", "goApi.terminationGracePeriodSeconds=60")
	if ok["terminationGracePeriodSeconds"] != 60 {
		t.Errorf("grace = %v, want 60", ok["terminationGracePeriodSeconds"])
	}
	for _, sets := range [][]string{
		{"--set", "goApi.terminationGracePeriodSeconds=40"}, // exactly sleep (10) + shutdown (30)
		{"--set", "goApi.terminationGracePeriodSeconds=44"}, // one second under the +5 margin
		{"--set", "goApi.drain.preStopSeconds=15", "--set", "goApi.shutdownTimeout=40s", "--set", "goApi.terminationGracePeriodSeconds=59"},
		{"--set", "goApi.shutdownTimeout=300s"}, // default grace 45 < 10 + 300 + 5
	} {
		out := renderGoAPIFails(t, sets...)
		for _, key := range []string{"goApi.terminationGracePeriodSeconds", "goApi.drain.preStopSeconds", "goApi.shutdownTimeout"} {
			if !strings.Contains(out, key) {
				t.Errorf("%v: refusal does not name %s:\n%.500s", sets, key, out)
			}
		}
	}
}

func TestGoAPIDrainValuesAreWholeNonNegativeSeconds(t *testing.T) {
	t.Parallel()

	for _, sets := range [][]string{
		{"--set", "goApi.drain.preStopSeconds=-1"},
		{"--set", "goApi.drain.preStopSeconds=1.5"},
		{"--set", "goApi.drain.preStopSeconds=abc"},
		{"--set", "goApi.shutdownTimeout=30"},
		{"--set", "goApi.shutdownTimeout=1m"},
		{"--set", "goApi.shutdownTimeout=0s"},
	} {
		renderGoAPIFails(t, sets...)
	}
}

func TestGoAPIShutdownTimeoutHasOneOwner(t *testing.T) {
	t.Parallel()

	renderGoAPIFails(t, "--set-json", `goApi.extraArgs=["--shutdown-timeout=5m"]`)
	renderGoAPIFails(t, "--set-json", `goApi.extraEnv=[{"name":"DEV_HEALTH_SHUTDOWN_TIMEOUT","value":"5m"}]`)
}

// Only the go-api pod drains: no other workload of the chart gets a preStop hook from this value.
func TestGoAPIDrainDoesNotTouchOtherWorkloads(t *testing.T) {
	t.Parallel()

	out, err := helmOutput("template", "drain-others", ".", "--set", "goApi.enabled=true")
	if err != nil {
		t.Fatalf("render: %v\n%s", err, out)
	}
	for _, document := range strings.Split(string(out), "\n---") {
		// auth-service renders beside go-api (phase 4) with its own drain hook, authService.drain (auth_service_drain_test.go).
		if strings.Contains(document, "# Source: dev-health/templates/go-api-deployment.yaml\n") || strings.Contains(document, "# Source: dev-health/templates/auth-service.yaml\n") {
			continue
		}
		if strings.Contains(document, "preStop:") && strings.Contains(document, "sleep:") {
			head := document
			if len(head) > 200 {
				head = head[:200]
			}
			t.Errorf("a non-go-api document carries a preStop sleep:\n%s", head)
		}
	}
}

// The values are bounded before any arithmetic: Sprig's add wraps near int64 max, which rendered a
// grace period far below the sleep (review of CHAOS-10718), and dho api refuses a shutdown timeout
// above 3 hours (internal/platform/config maximumShutdownTimeout).
func TestGoAPIDrainValuesAreBounded(t *testing.T) {
	t.Parallel()

	for _, sets := range [][]string{
		{"--set", "goApi.drain.preStopSeconds=9223372036854775806"},
		{"--set", "goApi.drain.preStopSeconds=601"},
		{"--set", "goApi.shutdownTimeout=10801s", "--set", "goApi.terminationGracePeriodSeconds=20000"},
		{"--set", "goApi.shutdownTimeout=9223372036854775806s", "--set", "goApi.terminationGracePeriodSeconds=45"},
		{"--set", "goApi.terminationGracePeriodSeconds=86401"},
		{"--set", "goApi.terminationGracePeriodSeconds=9223372036854775806"},
	} {
		// The schema refuses these too; the template must refuse them alone (a values file can skip the
		// schema), so run both ways.
		if out := renderGoAPIFails(t, sets...); !strings.Contains(out, "goApi") {
			t.Errorf("%v: refusal names no goApi key:\n%.300s", sets, out)
		}
		if out := renderGoAPIFails(t, append(append([]string{}, sets...), "--skip-schema-validation")...); !strings.Contains(out, "goApi.") {
			t.Errorf("%v: the template alone does not refuse, or names no goApi key:\n%.300s", sets, out)
		}
	}
	spec := goAPIPodSpec(t, "--set", "goApi.drain.preStopSeconds=600", "--set", "goApi.shutdownTimeout=10800s", "--set", "goApi.terminationGracePeriodSeconds=11405")
	if spec["terminationGracePeriodSeconds"] != 11405 {
		t.Errorf("the documented maxima do not render: grace %v", spec["terminationGracePeriodSeconds"])
	}
}
