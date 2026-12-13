package devhealth_test

import (
	"strings"
	"testing"
)

const orgsBackfillRemovedMsg = "authService.backfill.verb must be users-backfill or users-reconcile (orgs-backfill is removed: auth-service writes organizations and memberships)"

// The removed orgs-backfill verb only refuses in dho, so a Job naming it can only fail: the render refuses it first.
func TestBackfillVerbOrgsBackfillFailsRender(t *testing.T) {
	t.Parallel()

	for _, skip := range []bool{false, true} {
		args := withSets(backfillOn, "authService.backfill.verb=orgs-backfill")
		if skip {
			args = append(args, "--skip-schema-validation")
		}
		_, out, err := renderAuth(t, args...)
		if err == nil || !strings.Contains(out, orgsBackfillRemovedMsg) {
			t.Errorf("orgs-backfill (skip schema %v) rendered or failed on another rule: err=%v out=%.300s", skip, err, out)
		}
	}
}

func TestBackfillVerbsKeptStillRender(t *testing.T) {
	t.Parallel()

	for _, verb := range []string{"users-backfill", "users-reconcile"} {
		_, job := renderBackfill(t, withSets(backfillOn, "authService.backfill.verb="+verb))
		if job == nil {
			t.Errorf("verb %s renders no backfill Job", verb)
		}
	}
}
