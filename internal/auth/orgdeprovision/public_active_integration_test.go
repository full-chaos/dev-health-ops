//go:build integration

package orgdeprovision

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

func (e *env) publicActive(t *testing.T, ctx context.Context, orgID uuid.UUID) bool {
	t.Helper()
	var active bool
	if err := e.admin.QueryRow(ctx, `SELECT is_active FROM public.organizations WHERE id = $1`, orgID).Scan(&active); err != nil {
		t.Fatal(err)
	}
	return active
}

// With AUTH_ORG_WRITES_OWNED the deprovision sets go-api's is_active false in its commit, also for an organization auth
// had suspended before while go-api's row stayed active; without it, go-api's row is untouched.
func TestDeprovisionWritesPublicIsActiveOnlyWithTheSwitch(t *testing.T) {
	e := getEnv(t)
	ctx := context.Background()
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	switchedOrgs, err := org.New(org.Config{Pool: e.runtime, Schema: schema, Sessions: e.sessions, OrgWritesOwned: true})
	if err != nil {
		t.Fatal(err)
	}
	switched, err := New(Config{Pool: e.runtime, Schema: schema, Orgs: switchedOrgs, Memberships: e.members, Invites: e.invites, Sessions: e.sessions})
	if err != nil {
		t.Fatal(err)
	}

	off := e.seedOrg(t, ctx)
	if _, err := e.service.Deprovision(ctx, Input{OrgID: off, Authorize: allowOrg}); err != nil {
		t.Fatalf("switch off: %v", err)
	}
	if !e.publicActive(t, ctx, off) {
		t.Fatal("switch off: the deprovision wrote go-api's is_active")
	}

	on := e.seedOrg(t, ctx)
	if _, err := switched.Deprovision(ctx, Input{OrgID: on, Authorize: allowOrg}); err != nil {
		t.Fatalf("switch on: %v", err)
	}
	if e.publicActive(t, ctx, on) || e.live(t, ctx, on).active {
		t.Fatal("switch on: go-api's or auth's row is still active after the deprovision")
	}

	suspended := e.seedOrg(t, ctx)
	if err := e.orgs.Suspend(ctx, suspended, nil, org.Actor{}); err != nil {
		t.Fatal(err)
	}
	if !e.publicActive(t, ctx, suspended) {
		t.Fatal("a suspend with the switch off wrote go-api's is_active")
	}
	if _, err := switched.Deprovision(ctx, Input{OrgID: suspended, Authorize: allowOrg}); err != nil {
		t.Fatalf("switch on, suspended before: %v", err)
	}
	if e.publicActive(t, ctx, suspended) {
		t.Fatal("switch on: an organization suspended before kept go-api's row active")
	}
}
