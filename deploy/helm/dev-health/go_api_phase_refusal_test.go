package devhealth_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// CHAOS-13357 (D6862): go-api always runs users-owned and refuses to start without AUTH_PROXY_SESSIONS,
// AUTH_PROXY_LOCAL_LOGIN and AUTH_PROXY_CREDENTIALS, which the chart renders only at authService.phase 4. So
// goApi.enabled=true below phase 4 fails at helm template; go-api off renders at any phase.

const phaseRefusalText = "goApi.enabled=true needs authService.phase 4 with authService.usersOwnedStage owned: go-api always runs users-owned and does not start without AUTH_PROXY_SESSIONS, AUTH_PROXY_LOCAL_LOGIN and AUTH_PROXY_CREDENTIALS (docs/operate/runbooks/auth-users-owned-flip-and-rollback.md)"

// goAPIPhase4Inputs is every value auth-service needs at phase 4, stage owned. helmCommand puts it first in a
// render that enables go-api and names no phase, so the test's own values win.
var goAPIPhase4Inputs = func() []string {
	out := append([]string{}, authBase...)
	out = append(out, sessionReaders...)
	out = append(out, sessionSuccessor...)
	out = append(out, authTrusted...)
	out = append(out, phase3Secrets...)
	out = append(out, roleEnv("devhealth_query")...)
	return append(out, "--set", "authService.phase=4", "--set", "authService.usersOwnedStage=owned")
}()

// goAPIOwned renders go-api at phase 4, stage owned, with every precondition auth-service needs there. An extra
// that names another phase drops the stage, so a refusal case renders the check it names.
func goAPIOwned(extra ...string) []string {
	out := append([]string{"--set", "goApi.enabled=true"}, goAPIPhase4Inputs...)
	if slices.ContainsFunc(extra, func(a string) bool { return strings.HasPrefix(a, "authService.phase=") && a != "authService.phase=4" }) {
		out = append(out, "--set", "authService.usersOwnedStage=")
	}
	return append(out, extra...)
}

// withGoAPIPhase4 gives a render that enables go-api the phase 4 inputs, unless it names a phase or a values file.
func withGoAPIPhase4(args []string) []string {
	if len(args) == 0 || args[0] != "template" || !slices.Contains(args, "goApi.enabled=true") {
		return args
	}
	for _, a := range args {
		if strings.HasPrefix(a, "authService.phase=") || a == "-f" || a == "--values" || strings.HasPrefix(a, "--values=") {
			return args
		}
	}
	return append(append([]string{"template"}, goAPIPhase4Inputs...), args[1:]...)
}

func TestGoAPIRefusedBelowPhase4(t *testing.T) {
	t.Parallel()

	for phase := 0; phase <= 3; phase++ {
		t.Run(fmt.Sprintf("phase %d", phase), func(t *testing.T) {
			t.Parallel()

			_, out, err := renderAuth(t, phaseArgs(phase, "--set", "goApi.enabled=true")...)
			if err == nil {
				t.Fatalf("go-api at phase %d rendered; it must be refused", phase)
			}
			if !strings.Contains(out, phaseRefusalText) {
				t.Fatalf("the refusal is not the go-api phase message: %.600s", out)
			}
		})
	}
}

func TestGoAPIRendersAtPhase4(t *testing.T) {
	t.Parallel()

	for _, stage := range []string{"owned", "goApi"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()

			docs, out, err := renderAuth(t, goAPIOwned("--set", "authService.usersOwnedStage="+stage)...)
			if err != nil {
				t.Fatalf("go-api at phase 4 stage %s: %v\n%.600s", stage, err, out)
			}
			if authDoc(docs, "Deployment", "a-dev-health-go-api") == nil {
				t.Fatalf("phase 4 stage %s rendered no go-api Deployment", stage)
			}
		})
	}
}

func TestGoAPIOffRendersAtPhase0(t *testing.T) {
	t.Parallel()

	docs, out, err := renderAuth(t, "--set", "goApi.enabled=false", "--set", "authService.phase=0")
	if err != nil {
		t.Fatalf("go-api off at phase 0: %v\n%.600s", err, out)
	}
	if authDoc(docs, "Deployment", "a-dev-health-go-api") != nil {
		t.Fatal("go-api off rendered a go-api Deployment")
	}
}
