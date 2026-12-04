package devhealth_test

import (
	"encoding/json"
	"strings"
	"testing"
)

const orgWritesOwnedEnv = "AUTH_ORG_WRITES_OWNED"

// The four workloads the organization writes switch renders on: auth-service (the routes), the auth-migrate and
// auth-grants Jobs (the grant) and go-api (the callers).
var orgWritesOwnedTargets = []struct{ kind, name string }{
	{"Deployment", "a-dev-health-auth-service"},
	{"Job", "a-dev-health-auth-migrate"},
	{"Job", "a-dev-health-auth-grants"},
	{"Deployment", "a-dev-health-go-api"},
}

func orgWritesOwnedArgs(sets ...string) []string {
	return orgProvisioningArgs("4", append(append([]string{"--set", "goApi.authProxy.orgProvisioning=true"}, provisioningOn...), sets...)...)
}

// The default and false render the name nowhere: no document of the render holds AUTH_ORG_WRITES_OWNED, so no
// workload and no grant changes with this chart.
func TestOrgWritesOwnedDefaultAndFalseRenderNothing(t *testing.T) {
	t.Parallel()

	for _, extra := range [][]string{nil, {"--set", "authService.orgWritesOwned=false"}} {
		docs, out, err := renderAuth(t, orgWritesOwnedArgs(extra...)...)
		if err != nil {
			t.Fatalf("render: %v\n%.400s", err, out)
		}
		for _, target := range orgWritesOwnedTargets {
			if authDoc(docs, target.kind, target.name) == nil {
				t.Fatalf("no %s %s in the render", target.kind, target.name)
			}
		}
		for _, doc := range docs {
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), orgWritesOwnedEnv) {
				t.Errorf("a rendered document names %s with the switch off (%v)", orgWritesOwnedEnv, extra)
			}
		}
	}
}

// True renders AUTH_ORG_WRITES_OWNED=true on all four workloads, together, and on no other.
func TestOrgWritesOwnedTrueRendersOnAllFourAndNoOther(t *testing.T) {
	t.Parallel()

	docs, out, err := renderAuth(t, orgWritesOwnedArgs("--set", "authService.orgWritesOwned=true")...)
	if err != nil {
		t.Fatalf("render: %v\n%.400s", err, out)
	}
	for _, target := range orgWritesOwnedTargets {
		doc := authDoc(docs, target.kind, target.name)
		if doc == nil {
			t.Fatalf("no %s %s in the render", target.kind, target.name)
		}
		if value, set := containerEnvValue(t, doc, orgWritesOwnedEnv); !set || value != "true" {
			t.Errorf("%s %s=%q set=%v; want true", target.name, orgWritesOwnedEnv, value, set)
		}
	}
	if got := strings.Count(out, "name: "+orgWritesOwnedEnv); got != len(orgWritesOwnedTargets) {
		t.Errorf("the render names %s in %d env entries, want %d (one per target)", orgWritesOwnedEnv, got, len(orgWritesOwnedTargets))
	}
}

// The switch is a boolean, needs go-api's workload client (goApi.authProxy.orgProvisioning), and is the chart's value
// only: neither auth-service's nor go-api's extraEnv may set it.
func TestOrgWritesOwnedRefusals(t *testing.T) {
	t.Parallel()

	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"not a boolean": {orgWritesOwnedArgs("--set", "authService.orgWritesOwned=yes"), "orgWritesOwned"},
		"without org provisioning": {orgProvisioningArgs("4", "--set", "authService.orgWritesOwned=true"),
			"authService.orgWritesOwned needs goApi.authProxy.orgProvisioning"},
		"auth-service extraEnv": {orgWritesOwnedArgs("--set", "authService.extraEnv[1].name=AUTH_ORG_WRITES_OWNED", "--set-string", "authService.extraEnv[1].value=true"),
			"authService.extraEnv must not set AUTH_ORG_WRITES_OWNED"},
		"go-api extraEnv": {orgWritesOwnedArgs("--set", "goApi.extraEnv[0].name=AUTH_ORG_WRITES_OWNED", "--set-string", "goApi.extraEnv[0].value=true"),
			"goApi.extraEnv must not set AUTH_ORG_WRITES_OWNED"},
	} {
		_, out, err := renderAuth(t, c.args...)
		if err == nil || !strings.Contains(out, c.want) {
			t.Errorf("%s: err=%v, want a refusal naming %q; out=%.300s", name, err, c.want, out)
		}
	}
}
