package devhealth_test

import (
	"fmt"
	"strings"
	"testing"
)

var platformRolesReaders = []struct{ kind, name string }{
	{"Deployment", "a-dev-health-auth-service"},
	{"Deployment", "a-dev-health-go-api"},
	{"Deployment", "a-dev-health-query-api"},
	{"Job", "a-dev-health-auth-migrate"},
	{"Job", "a-dev-health-auth-grants"},
	// The River step reads it for the api role's users grants (postgres.APIPostureFor): the hook when it is on, the
	// migrate Job (--river) when it is off.
	{"Job", "a-dev-health-river-migrate"},
	{"Job", "a-dev-health-migrate"},
}

const platformRolesEnv = "AUTH_PLATFORM_ROLES_OWNED"

// Default and false render the switch nowhere, at phase 4 stage owned too.
func TestPlatformRolesOwnedFalseRendersNothing(t *testing.T) {
	t.Parallel()

	for _, extra := range [][]string{nil, {"--set", "authService.platformRolesOwned=false"}} {
		docs, out, err := renderAuth(t, phaseArgs(4, extra...)...)
		if err != nil {
			t.Fatalf("render: %v\n%.400s", err, out)
		}
		for _, target := range platformRolesReaders {
			doc := authDoc(docs, target.kind, target.name)
			if doc == nil {
				t.Fatalf("no %s %s in the render", target.kind, target.name)
			}
			if value, set := containerEnvValue(t, doc, platformRolesEnv); set {
				t.Errorf("%s sets %s=%q; want it unset", target.name, platformRolesEnv, value)
			}
		}
	}
}

// True renders AUTH_PLATFORM_ROLES_OWNED=true on every reader and the auth-backfill Job.
func TestPlatformRolesOwnedTrueRendersOnEverySite(t *testing.T) {
	t.Parallel()

	args := phaseArgs(4, "--set", "authService.platformRolesOwned=true")
	docs, out, err := renderAuth(t, args...)
	if err != nil {
		t.Fatalf("render: %v\n%.400s", err, out)
	}
	for _, target := range platformRolesReaders {
		doc := authDoc(docs, target.kind, target.name)
		if doc == nil {
			t.Fatalf("no %s %s in the render", target.kind, target.name)
		}
		if value, set := containerEnvValue(t, doc, platformRolesEnv); !set || value != "true" {
			t.Errorf("%s %s=%q set=%v; want true", target.name, platformRolesEnv, value, set)
		}
	}
	_, job := renderBackfill(t, platformRolesBackfillArgs("authService.platformRolesOwned=true"))
	if value, set := containerEnvValue(t, job, platformRolesEnv); !set || value != "true" {
		t.Errorf("auth-backfill Job %s=%q set=%v; want true", platformRolesEnv, value, set)
	}
}

// True needs users owned: below phase 4 and at stage goApi the render fails.
func TestPlatformRolesOwnedTrueNeedsUsersOwned(t *testing.T) {
	t.Parallel()

	for name, args := range map[string][]string{
		"phase 3":       phaseArgs(3, "--set", "authService.platformRolesOwned=true"),
		"phase 4 goApi": phaseArgs(4, "--set", "authService.usersOwnedStage=goApi", "--set", "authService.platformRolesOwned=true"),
		"phase 0":       {"--set", "authService.phase=0", "--set", "authService.platformRolesOwned=true"},
		"not a boolean": phaseArgs(4, "--set", "authService.platformRolesOwned=yes"),
	} {
		_, out, err := renderAuth(t, args...)
		if err == nil || !strings.Contains(out, "platformRolesOwned") {
			t.Errorf("%s: rendered: err=%v out=%.300s", name, err, out)
		}
	}
}

// The switch has one source: no extraEnv can set it.
func TestPlatformRolesOwnedCannotBeSetThroughExtraEnv(t *testing.T) {
	t.Parallel()

	for _, key := range []string{"authService.extraEnv", "goApi.extraEnv", "queryApi.extraEnv", "authService.backfill.extraEnv"} {
		entries := `[{"name":"AUTH_PLATFORM_ROLES_OWNED","value":"true"}]`
		if key == "queryApi.extraEnv" {
			entries = `[{"name":"QUERY_API_DATABASE_ROLE","value":"devhealth_query"},{"name":"AUTH_PLATFORM_ROLES_OWNED","value":"true"}]`
		}
		args := phaseArgs(4, "--set-json", key+"="+entries)
		if strings.HasPrefix(key, "authService.backfill") {
			args = append(platformRolesBackfillArgs(), "--set-json", key+"="+entries)
		}
		_, out, err := renderAuth(t, args...)
		if err == nil || !strings.Contains(out, key+" must not set AUTH_PLATFORM_ROLES_OWNED") && !strings.Contains(out, "AUTH_PLATFORM_ROLES_OWNED") {
			t.Errorf("%s: extraEnv rendered: err=%v out=%.300s", key, err, out)
		}
	}
}

func platformRolesBackfillArgs(sets ...string) []string {
	args := withSets(append(append([]string{}, backfillOn...), phase3Secrets...), append([]string{"authService.backfill.verb=users-reconcile",
		"authService.phase=4", "authService.usersOwnedStage=owned", "goApi.enabled=true"}, sets...)...)
	return append(append(append(args, sessionReaders...), sessionSuccessor...), authTrusted...)
}

// The check runs on every render, so it holds when no consumer renders: phase 0, go-api, query-api and the backfill Job off.
func TestPlatformRolesOwnedIsCheckedWithNoConsumerRendered(t *testing.T) {
	t.Parallel()

	base := []string{"--set", "web.enabled=false", "--set", "authService.phase=0", "--set", "goApi.enabled=false", "--set", "queryApi.enabled=false"}
	for name, set := range map[string][]string{
		"true":     {"--set", "authService.platformRolesOwned=true"},
		"null":     {"--set-json", "authService.platformRolesOwned=null"},
		"a string": {"--set", "authService.platformRolesOwned=yes"},
	} {
		_, out, err := renderAuth(t, append(append([]string{}, base...), set...)...)
		if err == nil || !strings.Contains(out, "platformRolesOwned") {
			t.Errorf("%s: rendered with no consumer: err=%v out=%.300s", name, err, out)
		}
	}
	if _, out, err := renderAuth(t, base...); err != nil {
		t.Fatalf("the default render with no consumer failed: %v\n%.300s", err, out)
	}
}

// With the River hook off the migrate Job runs the River step (--river), so it carries the switch; with the hook on the
// hook does. Either way the River step that grants the api role sees it.
func TestPlatformRolesOwnedReachesTheRiverStepWithTheHookOff(t *testing.T) {
	t.Parallel()

	for _, owned := range []bool{true, false} {
		args := phaseArgs(4, "--set", "migrations.hook.riverMigrate.enabled=false", "--set", fmt.Sprintf("authService.platformRolesOwned=%v", owned))
		docs, out, err := renderAuth(t, args...)
		if err != nil {
			t.Fatalf("render: %v\n%.400s", err, out)
		}
		if authDoc(docs, "Job", "a-dev-health-river-migrate") != nil {
			t.Fatal("the River hook rendered with migrations.hook.riverMigrate.enabled=false")
		}
		job := authDoc(docs, "Job", "a-dev-health-migrate")
		if job == nil {
			t.Fatal("no migrate Job in the render")
		}
		if !strings.Contains(fmt.Sprint(at(job, "spec", "template", "spec", "containers")), "--river") {
			t.Fatal("the migrate Job does not run the River step")
		}
		if value, set := containerEnvValue(t, job, platformRolesEnv); set != owned || (owned && value != "true") {
			t.Errorf("owned=%v: migrate Job %s=%q set=%v", owned, platformRolesEnv, value, set)
		}
	}
}

// migrations.hook.extraEnv is appended after the entries the chart renders on the River step and would shadow the
// switch rendered there, so the name is refused in it, whatever the value, with the River hook on, off, or the
// migration hook disabled.
func TestPlatformRolesOwnedIsRefusedInTheMigrationHookExtraEnv(t *testing.T) {
	t.Parallel()

	const want = "migrations.hook.extraEnv must not set " + platformRolesEnv
	for _, value := range []string{"maybe", "true", "false"} {
		for _, site := range riverOrgProvisioningSites {
			extra := []string{"--set", "migrations.hook.extraEnv[0].name=" + platformRolesEnv, "--set-string", "migrations.hook.extraEnv[0].value=" + value}
			_, out, err := renderAuth(t, riverSiteArgs(site.name, extra...)...)
			if err == nil {
				t.Errorf("%s: migrations.hook.extraEnv %s=%s rendered, want the refusal %q", site.name, platformRolesEnv, value, want)
			} else if !strings.Contains(out, want) {
				t.Errorf("%s: migrations.hook.extraEnv %s=%s: refusal %.300q, want %q", site.name, platformRolesEnv, value, out, want)
			}
		}
	}
	args := phaseArgs(4, "--set", "migrations.hook.enabled=false", "--set", "migrations.hook.extraEnv[0].name="+platformRolesEnv,
		"--set-string", "migrations.hook.extraEnv[0].value=maybe")
	_, out, err := renderAuth(t, args...)
	if err == nil {
		t.Errorf("migrations.hook.enabled=false: migrations.hook.extraEnv %s=maybe rendered, want the refusal %q", platformRolesEnv, want)
	} else if !strings.Contains(out, want) {
		t.Errorf("migrations.hook.enabled=false: refusal %.300q, want %q", out, want)
	}
}
