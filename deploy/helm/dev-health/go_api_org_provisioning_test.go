package devhealth_test

import (
	"strings"
	"testing"
)

// CHAOS-11858, CHAOS-10988: AUTH_PROXY_ORG_PROVISIONING, the go-api switch that
// sends organization reactivations, member and invite changes and organization
// deletions to auth-service first. Those routes refuse until auth-service owns
// users, so the switch needs phase 4. It
// has its own chart value, goApi.authProxy.orgProvisioning, because the chart
// refuses every AUTH_PROXY_* name through goApi.extraEnv. Off, it renders
// nothing: the manifests are what they were before the value existed.

const orgProvisioningEnv = "AUTH_PROXY_ORG_PROVISIONING"

// membershipRoutesOn sets AUTH_MEMBERSHIP_ROUTES=true on auth-service, the only way the chart mounts the provisioning
// routes (it has no value of its own).
var membershipRoutesOn = []string{"--set", "authService.extraEnv[0].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[0].value=true"}

func orgProvisioningArgs(phase string, sets ...string) []string {
	head := []string{"--set", "authService.phase=" + phase}
	if phase != "4" {
		head = append(head, "--set", "authService.usersOwnedStage=") // go-api is refused below 4; the refusal cases render there
	}
	return goAPIWithAuth(append(append(head, phase3Secrets...), sets...)...)
}

func TestOrgProvisioningOffRendersByteEqualToNoValueAtPhase4(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"4"} {
		base, baseOut, err := renderAuth(t, orgProvisioningArgs(phase)...)
		if err != nil {
			t.Fatalf("phase %s: render failed: %v\n%.400s", phase, err, baseOut)
		}
		_, offOut, err := renderAuth(t, orgProvisioningArgs(phase, "--set", "goApi.authProxy.orgProvisioning=false")...)
		if err != nil {
			t.Fatalf("phase %s, explicit off: render failed: %v\n%.400s", phase, err, offOut)
		}
		if offOut != baseOut {
			t.Errorf("phase %s: the render with orgProvisioning=false differs from the default render", phase)
		}
		if env := proxyEnv(t, base); env[orgProvisioningEnv] != "false" {
			t.Errorf("phase %s: the default render sets go-api %s=%q, want false", phase, orgProvisioningEnv, env[orgProvisioningEnv])
		}
		// go-api and the River step name it in every render, and as "false" by default.
		for _, value := range orgProvisioningEntryValues(baseOut) {
			if value != "false" {
				t.Errorf("phase %s: the default render sets %s=%q", phase, orgProvisioningEnv, value)
			}
		}
		if strings.Count(baseOut, orgProvisioningEnv) != len(orgProvisioningEntryValues(baseOut)) {
			t.Errorf("phase %s: the default render mentions %s outside an env entry", phase, orgProvisioningEnv)
		}
	}
}

func TestOrgProvisioningOnRendersTheSwitchTrueAndNothingElse(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"4"} {
		_, offOut, err := renderAuth(t, orgProvisioningArgs(phase, provisioningOn...)...)
		if err != nil {
			t.Fatalf("phase %s: render failed: %v\n%.400s", phase, err, offOut)
		}
		docs, onOut, err := renderAuth(t, orgProvisioningArgs(phase, append([]string{"--set", "goApi.authProxy.orgProvisioning=true"}, provisioningOn...)...)...)
		if err != nil {
			t.Fatalf("phase %s, on: render failed: %v\n%.400s", phase, err, onOut)
		}
		if got := proxyEnv(t, docs)[orgProvisioningEnv]; got != "true" {
			t.Fatalf("phase %s: %s = %q, want \"true\"", phase, orgProvisioningEnv, got)
		}
		// The switch is one env entry on go-api and on the River step that grants the api role (CHAOS-10867: the hook, and the migrate Job
		// when it runs the River step), "false" by default; turning it on changes those values and nothing else in the render.
		var sites []string
		for _, site := range []struct{ kind, name string }{{"Deployment", "a-dev-health-go-api"}, {"Job", "a-dev-health-river-migrate"}, {"Job", "a-dev-health-migrate"}} {
			if doc := authDoc(docs, site.kind, site.name); doc != nil {
				if value, set := containerEnvValue(t, doc, orgProvisioningEnv); set && value == "true" {
					sites = append(sites, site.name)
				}
			}
		}
		if len(sites) < 2 || sites[0] != "a-dev-health-go-api" {
			t.Fatalf("phase %s: the switch is on %v, want go-api and the River step", phase, sites)
		}
		if withoutOrgProvisioningEntries(offOut) != withoutOrgProvisioningEntries(onOut) {
			t.Errorf("phase %s: the switch changed the render beyond its own env entries", phase)
		}
		if len(orgProvisioningEntryValues(onOut)) != len(orgProvisioningEntryValues(offOut)) {
			t.Errorf("phase %s: the switch added %d env entries, want none (go-api and the River step render it in every render)", phase, len(orgProvisioningEntryValues(onOut))-len(orgProvisioningEntryValues(offOut)))
		}
		if cred := sessionsContainerEnv(t, docs, "Deployment", "a-dev-health-go-api")["AUTH_SESSION_ISSUE_CREDENTIAL"]; at(cred, "value") != "workload" {
			t.Errorf("phase %s: the switch is on and go-api's AUTH_SESSION_ISSUE_CREDENTIAL = %v, want workload", phase, cred)
		}
	}
}

func TestOrgProvisioningRefusals(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"on at phase 0": {orgProvisioningArgs("0", "--set", "goApi.authProxy.orgProvisioning=true"),
			"goApi.authProxy.orgProvisioning needs authService.phase 4"},
		"on at phase 1": {orgProvisioningArgs("1", "--set", "goApi.authProxy.orgProvisioning=true"),
			"goApi.authProxy.orgProvisioning needs authService.phase 4"},
		"on at phase 2": {orgProvisioningArgs("2", append([]string{"--set", "goApi.authProxy.orgProvisioning=true"}, membershipRoutesOn...)...),
			"goApi.authProxy.orgProvisioning needs authService.phase 4"},
		"on at phase 3": {orgProvisioningArgs("3", append([]string{"--set", "goApi.authProxy.orgProvisioning=true"}, membershipRoutesOn...)...),
			"goApi.authProxy.orgProvisioning needs authService.phase 4"},
		"a string": {orgProvisioningArgs("4", "--set-string", "goApi.authProxy.orgProvisioning=true"),
			"goApi.authProxy.orgProvisioning must be true or false"},
		"a number": {orgProvisioningArgs("4", "--set", "goApi.authProxy.orgProvisioning=1"),
			"goApi.authProxy.orgProvisioning must be true or false"},
		"another key beside it": {orgProvisioningArgs("4", "--set", "goApi.authProxy.orgProvisioning=true", "--set", "goApi.authProxy.sessions=true"),
			"goApi.authProxy is replaced by authService.phase"},
		"extraEnv": {orgProvisioningArgs("4", "--set", "goApi.extraEnv[0].name="+orgProvisioningEnv, "--set", "goApi.extraEnv[0].value=true"),
			"goApi.extraEnv must not set AUTH_PROXY_*"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, out, err := renderAuth(t, tc.args...)
			if err == nil {
				t.Fatal("the render succeeded; it must refuse")
			}
			if !strings.Contains(out, tc.want) {
				t.Fatalf("the refusal does not say %q: %.400s", tc.want, out)
			}
		})
	}
}

// The switch makes go-api call auth-service's provisioning routes, which exist only while AUTH_MEMBERSHIP_ROUTES is
// true on auth-service. The chart refuses the switch on without that setting (authService.extraEnv is the only way
// to set it), and renders it with it.
func TestOrgProvisioningNeedsTheAuthMembershipRoutes(t *testing.T) {
	t.Parallel()

	const want = "goApi.authProxy.orgProvisioning needs authService.extraEnv AUTH_MEMBERSHIP_ROUTES=true"
	on := []string{"--set", "goApi.authProxy.orgProvisioning=true"}
	for name, sets := range map[string][]string{
		"no setting":      on,
		"set false":       append(append([]string{}, on...), "--set", "authService.extraEnv[0].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[0].value=false"),
		"set empty":       append(append([]string{}, on...), "--set", "authService.extraEnv[0].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[0].value="),
		"another setting": append(append([]string{}, on...), "--set", "authService.extraEnv[0].name=AUTH_OTHER", "--set-string", "authService.extraEnv[0].value=true"),
		// auth-service reads the exact name, and the last entry with that name wins in the rendered env.
		"lower-case name": append(append([]string{}, on...), "--set", "authService.extraEnv[0].name=auth_membership_routes", "--set-string", "authService.extraEnv[0].value=true"),
		"true then false": append(append([]string{}, on...), "--set", "authService.extraEnv[0].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[0].value=true",
			"--set", "authService.extraEnv[1].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[1].value=false"),
		"upper-case value": append(append([]string{}, on...), "--set", "authService.extraEnv[0].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[0].value=TRUE"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, out, err := renderAuth(t, orgProvisioningArgs("4", sets...)...)
			if err == nil {
				t.Fatal("rendered; the switch on without the provisioning routes must be refused")
			}
			if !strings.Contains(out, want) {
				t.Fatalf("the refusal does not say %q: %.400s", want, out)
			}
		})
	}
	docs, out, err := renderAuth(t, orgProvisioningArgs("4", append(append([]string{}, on...), provisioningOn...)...)...)
	if err != nil {
		t.Fatalf("the switch on with the routes on: render failed: %v\n%.400s", err, out)
	}
	if got := proxyEnv(t, docs)[orgProvisioningEnv]; got != "true" {
		t.Fatalf("%s = %q, want \"true\"", orgProvisioningEnv, got)
	}
	// false then true: the last entry wins, and it is true.
	lastTrue := append(append([]string{}, on...), "--set", "authService.extraEnv[0].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[0].value=false",
		"--set", "authService.extraEnv[1].name=AUTH_MEMBERSHIP_ROUTES", "--set-string", "authService.extraEnv[1].value=true")
	if _, out, err := renderAuth(t, orgProvisioningArgs("4", append(lastTrue, provisioningInputs...)...)...); err != nil {
		t.Fatalf("false then true: render failed: %v\n%.400s", err, out)
	}
	if docs, out, err := renderAuth(t, orgProvisioningArgs("4", membershipRoutesOn...)...); err != nil || proxyEnv(t, docs)[orgProvisioningEnv] != "false" || strings.Contains(strings.Join(orgProvisioningEntryValues(out), ","), "true") {
		t.Fatalf("the routes on with the switch off: err=%v; want a render in which no site carries the switch true", err)
	}
}
