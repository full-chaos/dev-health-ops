package devhealth_test

import (
	"strings"
	"testing"
)

// CHAOS-13360: phase 4 alone is users owned. authService.usersOwnedStage is a retired no-op (owned or empty), so every
// phase 4 render gives auth-service, the auth Jobs and go-api the AUTH_USERS_OWNED switch.

func stageArgs(phase, stage string, extra ...string) []string {
	sets := []string{"--set", "authService.phase=" + phase}
	sets = append(sets, "--set", "authService.usersOwnedStage="+stage)
	return append(goAPIWithAuth(append(sets, phase3Secrets...)...), extra...)
}

var usersOwnedReaders = []struct{ kind, name string }{
	{"Deployment", "a-dev-health-auth-service"},
	{"Job", "a-dev-health-auth-migrate"},
	{"Job", "a-dev-health-auth-grants"},
}

func TestUsersOwnedStageValueIsClosed(t *testing.T) {
	t.Parallel()

	for _, bad := range []string{"goApi", "GoApi", "go-api", "both", "true"} {
		_, out, err := renderAuth(t, stageArgs("4", bad)...)
		if err == nil || !strings.Contains(out, "usersOwnedStage") {
			t.Errorf("stage %q rendered: err=%v out=%.300s", bad, err, out)
		}
	}
}

func TestStageOwnedGivesEveryReaderTheSwitch(t *testing.T) {
	docs, out, err := renderAuth(t, stageArgs("4", "owned")...)
	if err != nil {
		t.Fatalf("stage owned: render: %v\n%.400s", err, out)
	}
	for _, target := range append(usersOwnedReaders, struct{ kind, name string }{"Deployment", "a-dev-health-go-api"}) {
		doc := authDoc(docs, target.kind, target.name)
		if doc == nil {
			t.Fatalf("stage owned: no %s %s", target.kind, target.name)
		}
		if value, set := containerEnvValue(t, doc, "AUTH_USERS_OWNED"); !set || value != "true" {
			t.Errorf("stage owned: %s AUTH_USERS_OWNED=%q set=%v; want true", target.name, value, set)
		}
	}
}

// Owned auth-service never renders beside a go-api that does not forward (go-api off in this release).
func TestPhase4IsRefusedWithoutGoAPIForward(t *testing.T) {
	t.Parallel()

	_, out, err := renderAuth(t, stageArgs("4", "owned", "--set", "goApi.enabled=false")...)
	if err == nil || !strings.Contains(out, "authService.phase 4 needs go-api") {
		t.Fatalf("phase 4 without go-api rendered: err=%v out=%.300s", err, out)
	}
}

// At phase 4 the pair (auth-service owned, go-api not on forward) never renders.
func TestNoRenderPairsOwnedAuthServiceWithANonForwardingGoAPI(t *testing.T) {
	t.Parallel()

	for _, c := range []struct{ phase, stage string }{{"4", "owned"}} {
		docs, out, err := renderAuth(t, stageArgs(c.phase, c.stage)...)
		if err != nil {
			t.Fatalf("phase %s stage %q: render: %v\n%.300s", c.phase, c.stage, err, out)
		}
		owned, _ := containerEnvValue(t, authDoc(docs, "Deployment", "a-dev-health-auth-service"), "AUTH_USERS_OWNED")
		forward := proxyEnv(t, docs)["AUTH_PROXY_CREDENTIALS"] == "true"
		if owned == "true" && !forward {
			t.Errorf("phase %s stage %q: auth-service owned, go-api not forwarding", c.phase, c.stage)
		}
	}
}

// users-reconcile is the post-flip detection net: a read-only verb, so no --dry-run flag, whatever dryRun says.
func TestBackfillJobRendersUsersReconcileWithoutDryRunFlag(t *testing.T) {
	t.Parallel()

	for _, dry := range []string{"true", "false"} {
		args := append(stageArgs("4", "owned"), "--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=users-reconcile",
			"--set", "authService.backfill.runId=rc1", "--set", "authService.backfill.dryRun="+dry)
		_, job := renderBackfill(t, args)
		got := jobArgs(t, job)
		if len(got) != 3 || got[0] != "auth" || got[1] != "users-reconcile" || !strings.HasPrefix(got[2], "--batch=") {
			t.Errorf("dryRun=%s: users-reconcile Job args = %v, want [auth users-reconcile --batch=N]", dry, got)
		}
	}
}
