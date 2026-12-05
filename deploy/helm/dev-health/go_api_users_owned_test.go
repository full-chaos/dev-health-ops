package devhealth_test

import (
	"strings"
	"testing"
)

// The switch has one source: go-api's extraEnv cannot set it.
func TestGoAPIUsersOwnedCannotBeSetThroughExtraEnv(t *testing.T) {
	t.Parallel()

	_, out, err := renderAuth(t, goAPIWithAuth("--set-json", `goApi.extraEnv=[{"name":"AUTH_USERS_OWNED","value":"true"}]`)...)
	if err == nil || !strings.Contains(out, "goApi.extraEnv must not set AUTH_USERS_OWNED") {
		t.Fatalf("extraEnv AUTH_USERS_OWNED rendered: err=%v out=%.300s", err, out)
	}
}

// Phase 4: go-api owns the users switch and forwards the credential routes.
func TestGoAPIUsersOwnedAndCredentialsProxyRenderAtPhase4(t *testing.T) {
	t.Parallel()

	docs, out, err := renderAuth(t, goAPIWithAuth(append([]string{"--set", "authService.phase=4", "--set", "authService.usersOwnedStage=owned"}, phase3Secrets...)...)...)
	if err != nil {
		t.Fatalf("phase 4: render: %v\n%.400s", err, out)
	}
	if value, set := containerEnvValue(t, authDoc(docs, "Deployment", "a-dev-health-go-api"), "AUTH_USERS_OWNED"); !set || value != "true" {
		t.Errorf("phase 4: go-api AUTH_USERS_OWNED=%q set=%v; want true", value, set)
	}
	if got := proxyEnv(t, docs)["AUTH_PROXY_CREDENTIALS"]; got != "true" {
		t.Errorf("phase 4: go-api AUTH_PROXY_CREDENTIALS=%q; want true", got)
	}
}
