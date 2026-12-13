package devhealth_test

import (
	"strings"
	"testing"
)

// Phase 4 alone is users owned: every phase 4 render gives auth-service, the auth Jobs and go-api the AUTH_USERS_OWNED
// switch, with no stage key.

func ownedArgs(phase string, extra ...string) []string {
	sets := []string{"--set", "authService.phase=" + phase}
	return append(goAPIWithAuth(append(sets, phase3Secrets...)...), extra...)
}

var usersOwnedReaders = []struct{ kind, name string }{
	{"Deployment", "a-dev-health-auth-service"},
	{"Job", "a-dev-health-auth-migrate"},
	{"Job", "a-dev-health-auth-grants"},
}

func TestPhase4GivesEveryReaderTheSwitch(t *testing.T) {
	docs, out, err := renderAuth(t, ownedArgs("4")...)
	if err != nil {
		t.Fatalf("phase 4: render: %v\n%.400s", err, out)
	}
	for _, target := range append(usersOwnedReaders, struct{ kind, name string }{"Deployment", "a-dev-health-go-api"}) {
		doc := authDoc(docs, target.kind, target.name)
		if doc == nil {
			t.Fatalf("phase 4: no %s %s", target.kind, target.name)
		}
		if value, set := containerEnvValue(t, doc, "AUTH_USERS_OWNED"); !set || value != "true" {
			t.Errorf("phase 4: %s AUTH_USERS_OWNED=%q set=%v; want true", target.name, value, set)
		}
	}
}

// Owned auth-service never renders beside a go-api that does not forward (go-api off in this release).
func TestPhase4IsRefusedWithoutGoAPIForward(t *testing.T) {
	t.Parallel()

	_, out, err := renderAuth(t, ownedArgs("4", "--set", "goApi.enabled=false")...)
	if err == nil || !strings.Contains(out, "authService.phase 4 needs go-api") {
		t.Fatalf("phase 4 without go-api rendered: err=%v out=%.300s", err, out)
	}
}

// At phase 4 the pair (auth-service owned, go-api not on forward) never renders.
func TestNoRenderPairsOwnedAuthServiceWithANonForwardingGoAPI(t *testing.T) {
	t.Parallel()

	docs, out, err := renderAuth(t, ownedArgs("4")...)
	if err != nil {
		t.Fatalf("phase 4: render: %v\n%.300s", err, out)
	}
	owned, _ := containerEnvValue(t, authDoc(docs, "Deployment", "a-dev-health-auth-service"), "AUTH_USERS_OWNED")
	forward := proxyEnv(t, docs)["AUTH_PROXY_CREDENTIALS"] == "true"
	if owned == "true" && !forward {
		t.Error("phase 4: auth-service owned, go-api not forwarding")
	}
}

// users-reconcile is the post-flip detection net: a read-only verb, so no --dry-run flag, whatever dryRun says.
func TestBackfillJobRendersUsersReconcileWithoutDryRunFlag(t *testing.T) {
	t.Parallel()

	for _, dry := range []string{"true", "false"} {
		args := append(ownedArgs("4"), "--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=users-reconcile",
			"--set", "authService.backfill.runId=rc1", "--set", "authService.backfill.dryRun="+dry)
		_, job := renderBackfill(t, args)
		got := jobArgs(t, job)
		if len(got) != 3 || got[0] != "auth" || got[1] != "users-reconcile" || !strings.HasPrefix(got[2], "--batch=") {
			t.Errorf("dryRun=%s: users-reconcile Job args = %v, want [auth users-reconcile --batch=N]", dry, got)
		}
	}
}
