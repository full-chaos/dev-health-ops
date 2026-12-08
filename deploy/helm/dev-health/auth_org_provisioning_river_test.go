package devhealth_test

import (
	"regexp"
	"strings"
	"testing"
)

// riverSwitchEntry is one rendered AUTH_PROXY_ORG_PROVISIONING env entry. go-api renders it only when on; the River step renders it
// in every render, so the default render holds it with "false" on the River sites and nowhere else.
var riverSwitchEntry = regexp.MustCompile(`(?m)^\s*- name: AUTH_PROXY_ORG_PROVISIONING\n\s*value: "(true|false)"\n`)

func orgProvisioningEntryValues(out string) []string {
	var values []string
	for _, m := range riverSwitchEntry.FindAllStringSubmatch(out, -1) {
		values = append(values, m[1])
	}
	return values
}

func withoutOrgProvisioningEntries(out string) string {
	return riverSwitchEntry.ReplaceAllString(out, "")
}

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

// The River step carries BOTH names in every render, "true" or "false", so neither is ever inherited from the hook's Secret, the
// Job's ConfigMap or its extraEnv: an env entry beats an envFrom key of the same name. Each value is the one go-api carries (go-api
// omits a switch that is off).
func TestRiverStepAlwaysRendersBothAuthTableSwitchesWithTheGoAPIValues(t *testing.T) {
	t.Parallel()

	for name, c := range map[string]struct {
		phase string
		extra []string
		want  map[string]string
	}{
		"phase 4, switch off": {"4", nil, map[string]string{riverOrgProvisioningEnv: "false", riverUsersOwnedEnv: "true"}},
		"phase 4, switch on":  {"4", append([]string{"--set", "goApi.authProxy.orgProvisioning=true"}, riverOrgProvisioningOn...), map[string]string{riverOrgProvisioningEnv: "true", riverUsersOwnedEnv: "true"}},
		"phase 0":             {"0", []string{"--set", "goApi.enabled=false"}, map[string]string{riverOrgProvisioningEnv: "false", riverUsersOwnedEnv: "false"}},
	} {
		for _, site := range riverOrgProvisioningSites {
			args := append(append(orgProvisioningArgs(c.phase), riverHookSets...), c.extra...)
			if site.name == "a-dev-health-migrate" {
				args = append(args, "--set", "migrations.hook.riverMigrate.enabled=false")
			}
			docs, out, err := renderAuth(t, args...)
			if err != nil {
				t.Fatalf("%s, %s: render: %v\n%.400s", name, site.name, err, out)
			}
			river := authDoc(docs, site.kind, site.name)
			if river == nil {
				t.Fatalf("%s: %s is missing from the render", name, site.name)
			}
			goAPI := authDoc(docs, "Deployment", "a-dev-health-go-api")
			for env, want := range c.want {
				got, set := containerEnvValue(t, river, env)
				if !set || got != want {
					t.Errorf("%s: %s %s=%q set=%v, want %q", name, site.name, env, got, set, want)
				}
				if c.phase != "4" {
					continue // go-api renders only at phase 4
				}
				if goValue, goSet := containerEnvValue(t, goAPI, env); !goSet || goValue != got {
					t.Errorf("%s: %s %s=%q but go-api has %q (set=%v)", name, site.name, env, got, goValue, goSet)
				}
			}
		}
	}
}

// The hook with an external Secret still carries both names itself.
func TestRiverHookDoesNotInheritTheAuthTableSwitchesFromItsExternalSecret(t *testing.T) {
	t.Parallel()

	args := append(append(orgProvisioningArgs("4"), riverHookSets...), "--set", "secrets.create=false", "--set", "secrets.externalSecretName=app-external", "--set", "migrations.hook.externalSecretName=river-external")
	docs, out, err := renderAuth(t, args...)
	if err != nil {
		t.Fatalf("render: %v\n%.400s", err, out)
	}
	hook := authDoc(docs, "Job", "a-dev-health-river-migrate")
	if hook == nil {
		t.Fatal("the River hook is missing from the render")
	}
	for env, want := range map[string]string{riverOrgProvisioningEnv: "false", riverUsersOwnedEnv: "true"} {
		if got, set := containerEnvValue(t, hook, env); !set || got != want {
			t.Errorf("the River hook %s=%q set=%v, want %q beside its external Secret", env, got, set, want)
		}
	}
}

// The two names are reserved: migrations.hook.extraEnv is appended after the rendered entries and would shadow them.
func TestAuthTableSwitchesAreRefusedInTheMigrationHookExtraEnv(t *testing.T) {
	t.Parallel()

	for _, env := range []string{riverOrgProvisioningEnv, riverUsersOwnedEnv} {
		for _, value := range []string{"true", "false"} {
			for _, site := range riverOrgProvisioningSites {
				extra := []string{"--set", "migrations.hook.extraEnv[0].name=" + env, "--set-string", "migrations.hook.extraEnv[0].value=" + value}
				_, out, err := renderAuth(t, riverSiteArgs(site.name, extra...)...)
				if err == nil {
					t.Errorf("%s: migrations.hook.extraEnv %s=%s rendered, want a refusal", site.name, env, value)
					continue
				}
				if !strings.Contains(out, env) || !strings.Contains(out, "migrations.hook.extraEnv") {
					t.Errorf("%s: the refusal %.300q does not name %s and migrations.hook.extraEnv", site.name, out, env)
				}
			}
		}
	}
}

// go-api renders both names too, "true" or "false", so an env source (goApi.envFrom over a Secret or ConfigMap the chart does not own)
// cannot hand it a different value than the River step carries: an env entry beats an envFrom key of the same name. (Main also refuses
// the chart's own config for these names; an external source is what is left, and it is invisible in the render.)
func TestGoAPIRendersBothAuthTableSwitchesExplicitlyAgainstEnvFrom(t *testing.T) {
	t.Parallel()

	args := append(append(orgProvisioningArgs("4"), riverHookSets...),
		"--set-json", `goApi.envFrom=[{"secretRef":{"name":"external-auth-switches"}}]`)
	docs, out, err := renderAuth(t, args...)
	if err != nil {
		t.Fatalf("render: %v\n%.400s", err, out)
	}
	goAPI := authDoc(docs, "Deployment", "a-dev-health-go-api")
	river := authDoc(docs, "Job", "a-dev-health-river-migrate")
	if goAPI == nil || river == nil {
		t.Fatal("go-api or the River hook is missing from the render")
	}
	for env, want := range map[string]string{riverOrgProvisioningEnv: "false", riverUsersOwnedEnv: "true"} {
		for name, doc := range map[string]map[string]any{"go-api": goAPI, "River hook": river} {
			if got, set := containerEnvValue(t, doc, env); !set || got != want {
				t.Errorf("%s %s=%q set=%v, want %q rendered explicitly (the values say so; the external envFrom source may say otherwise)", name, env, got, set, want)
			}
		}
	}
}

// The reserved names are refused in migrations.hook.extraEnv whether or not the migration hook renders.
func TestAuthTableSwitchesAreRefusedWithTheMigrationHookDisabled(t *testing.T) {
	t.Parallel()

	for _, env := range []string{riverOrgProvisioningEnv, riverUsersOwnedEnv} {
		args := append(orgProvisioningArgs("4"), "--set", "migrations.hook.enabled=false",
			"--set", "migrations.hook.extraEnv[0].name="+env, "--set-string", "migrations.hook.extraEnv[0].value=true")
		_, out, err := renderAuth(t, args...)
		if err == nil {
			t.Errorf("migrations.hook.enabled=false with %s in migrations.hook.extraEnv rendered, want a refusal", env)
			continue
		}
		if !strings.Contains(out, env) || !strings.Contains(out, "migrations.hook.extraEnv") {
			t.Errorf("the refusal %.300q does not name %s and migrations.hook.extraEnv", out, env)
		}
	}
}
