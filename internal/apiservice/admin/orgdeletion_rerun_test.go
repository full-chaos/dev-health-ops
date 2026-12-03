package admin

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
)

// sequenceProvisioner answers each Deprovision call with the next error (nil when none is left).
type sequenceProvisioner struct {
	authprovision.Provisioner
	errs  []error
	calls int
}

func (p *sequenceProvisioner) Deprovision(context.Context, uuid.UUID, uuid.UUID) error {
	var err error
	if p.calls < len(p.errs) {
		err = p.errs[p.calls]
	}
	p.calls++
	return err
}

// CHAOS-10867: a delete refused because membership rows remain (reduced api grant) runs again after the side effects that ran
// before the purge have already run once. Each of the three is safe to run a second time: the ACR disable and revoke are repeated
// calls with the same arguments, the auth deprovision of an organization auth-service no longer holds (organization_not_found)
// is a success, and the PagerDuty revoke finds nothing owed and makes no call and no write. The purge then goes through.
func TestOrgDeleteSideEffectsAreSafeToRepeatOnASecondRun(t *testing.T) {
	ctx := policy.WithUser(context.Background(), deleteActor)

	log := &orderLog{}
	revoker := &recordingOrgRevoker{log: log}
	var logs bytes.Buffer
	acr := deleteHandlers(&deleteDB{log: log, rows: 1}, revoker, &logs)
	for run := 1; run <= 2; run++ {
		if err := acr.revokeACRBeforeDelete(ctx, purgeOrg); err != nil {
			t.Fatalf("ACR disable and revoke, run %d: %v", run, err)
		}
	}
	if len(revoker.calls) != 2 || revoker.calls[0] != revoker.calls[1] || strings.Join(log.steps, ",") != "db:disable,acr-revoke,db:disable,acr-revoke" {
		t.Errorf("ACR calls %+v, steps %v; want the same disable and revoke twice", revoker.calls, log.steps)
	}

	auth := &sequenceProvisioner{errs: []error{nil, &authprovision.Refused{Status: http.StatusNotFound, Reason: "organization_not_found"}}}
	deprovision := purgeHandlers(&provisionDB{}, true)
	deprovision.orgProvision = auth
	for run := 1; run <= 2; run++ {
		if err := deprovision.deprovisionBeforeDelete(ctx, purgeOrg); err != nil {
			t.Fatalf("auth deprovision, run %d: %v", run, err)
		}
	}
	if auth.calls != 2 {
		t.Errorf("auth deprovision calls = %d, want 2", auth.calls)
	}

	db := &provisionDB{rows: map[string][]any{
		"SELECT EXISTS (SELECT 1 FROM provider_oauth_revocations": {false},
		"SELECT count(*) FROM memberships WHERE org_id = $1":      {int64(1)},
	}}
	pd := purgeHandlers(db, true)
	for run := 1; run <= 2; run++ {
		if err := pd.orgDeletionRevokePagerDuty(ctx, purgeOrg.String()); err != nil {
			t.Fatalf("PagerDuty revoke, run %d: %v", run, err)
		}
	}
	for _, step := range db.log {
		if step == "BEGIN" || strings.Contains(step, "DELETE") || strings.Contains(step, "UPDATE") {
			t.Errorf("the PagerDuty revoke with nothing owed wrote or began a transaction: %q", step)
		}
	}

	// First run: a membership row is left, the purge refuses. Second run, after auth-service removed it: the purge goes through.
	if err := pd.orgDeletionPurgePostgres(ctx, purgeOrg, purgeOrg.String(), purgeResult()); !errors.Is(err, errOrgDeletionMembershipsRemain) {
		t.Fatalf("first purge: err = %v, want the refusal", err)
	}
	db.rows["SELECT count(*) FROM memberships WHERE org_id = $1"] = []any{int64(0)}
	if err := pd.orgDeletionPurgePostgres(ctx, purgeOrg, purgeOrg.String(), purgeResult()); err != nil {
		t.Fatalf("second purge: %v", err)
	}
}

// The refusal's log line and the 409 body both say to retry the delete after auth-service removes the memberships.
func TestOrgDeleteMembershipRefusalTellsTheOperatorToRetry(t *testing.T) {
	const retry = "retry the delete after auth-service removes the memberships"
	if !strings.Contains(orgDeletionMembershipsRemainDetail, retry) {
		t.Errorf("the 409 body %q lacks %q", orgDeletionMembershipsRemainDetail, retry)
	}
	var logs bytes.Buffer
	h := &handlers{logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	h.logMembershipsRemain(context.Background(), purgeOrg.String(), errOrgDeletionMembershipsRemain)
	if line := logs.String(); !strings.Contains(line, retry) || !strings.Contains(line, purgeOrg.String()) || !strings.Contains(line, `"level":"WARN"`) {
		t.Errorf("the refusal log line %q lacks the retry text, the org id or the WARN level", line)
	}
}
