package devhealth_test

import (
	"testing"
)

// The River step that grants the api role reads AUTH_PROXY_ORG_PROVISIONING and AUTH_USERS_OWNED (CHAOS-10867): the api role
// loses its direct writes on memberships, org_invites and organizations only when both are on, and go-api's readiness reads the
// same two. So the hook (or, with the hook off, the migrate Job that runs the River step) carries the go-api values.
var riverOrgProvisioningSites = []struct{ kind, name string }{
	{"Job", "a-dev-health-river-migrate"},
	{"Job", "a-dev-health-migrate"},
}

const (
	riverOrgProvisioningEnv = "AUTH_PROXY_ORG_PROVISIONING"
	riverUsersOwnedEnv      = "AUTH_USERS_OWNED"
)

// riverOrgProvisioningOn is auth-service's routes plus go-api's start-up inputs for the switch: a workload token and its issuer
// (the chart refuses the switch without them).
var riverOrgProvisioningOn = append(append([]string{}, membershipRoutesOn...), "--set-json",
	`goApi.extraEnv=[{"name":"AUTH_WORKLOAD_SUBJECT_FILE","value":"/var/run/dev-health/workload/token"},{"name":"AUTH_WORKLOAD_ISSUER","value":"https://auth.example"}]`)

func riverSiteArgs(site string, extra ...string) []string {
	if site == "a-dev-health-migrate" {
		extra = append(extra, "--set", "migrations.hook.riverMigrate.enabled=false")
	}
	return append(append(orgProvisioningArgs("4"), riverHookSets...), extra...)
}

// With the switch on, the River step carries AUTH_PROXY_ORG_PROVISIONING=true and AUTH_USERS_OWNED=true, the values go-api carries.
func TestOrgProvisioningReachesTheRiverStepWithTheGoAPIValues(t *testing.T) {
	t.Parallel()

	for _, site := range riverOrgProvisioningSites {
		docs, out, err := renderAuth(t, riverSiteArgs(site.name, append([]string{"--set", "goApi.authProxy.orgProvisioning=true"}, riverOrgProvisioningOn...)...)...)
		if err != nil {
			t.Fatalf("%s: render: %v\n%.400s", site.name, err, out)
		}
		goAPI := authDoc(docs, "Deployment", "a-dev-health-go-api")
		river := authDoc(docs, site.kind, site.name)
		if goAPI == nil || river == nil {
			t.Fatalf("%s: go-api or the River step is missing from the render", site.name)
		}
		for _, env := range []string{riverOrgProvisioningEnv, riverUsersOwnedEnv} {
			want, wantSet := containerEnvValue(t, goAPI, env)
			got, gotSet := containerEnvValue(t, river, env)
			if !wantSet || want != "true" {
				t.Fatalf("go-api %s=%q set=%v; want true", env, want, wantSet)
			}
			if gotSet != wantSet || got != want {
				t.Errorf("%s %s=%q set=%v; go-api has %q", site.name, env, got, gotSet, want)
			}
		}
	}
}

// With the switch off (the default) the River step carries no AUTH_PROXY_ORG_PROVISIONING; its AUTH_USERS_OWNED is go-api's.
func TestOrgProvisioningOffLeavesTheRiverStepWithoutTheSwitch(t *testing.T) {
	t.Parallel()

	for _, site := range riverOrgProvisioningSites {
		docs, out, err := renderAuth(t, riverSiteArgs(site.name)...)
		if err != nil {
			t.Fatalf("%s: render: %v\n%.400s", site.name, err, out)
		}
		river := authDoc(docs, site.kind, site.name)
		if river == nil {
			t.Fatalf("%s: the River step is missing from the render", site.name)
		}
		if value, set := containerEnvValue(t, river, riverOrgProvisioningEnv); set {
			t.Errorf("%s sets %s=%q; want it unset", site.name, riverOrgProvisioningEnv, value)
		}
		goAPI := authDoc(docs, "Deployment", "a-dev-health-go-api")
		want, wantSet := containerEnvValue(t, goAPI, riverUsersOwnedEnv)
		if got, gotSet := containerEnvValue(t, river, riverUsersOwnedEnv); gotSet != wantSet || got != want {
			t.Errorf("%s %s=%q set=%v; go-api has %q set=%v", site.name, riverUsersOwnedEnv, got, gotSet, want, wantSet)
		}
	}
}
