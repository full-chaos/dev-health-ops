package org

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/audit"
)

// A tier apply names a billing tier, a positive intent sequence and a source; managed_by comes only from the admin
// source, which must name one.
func TestValidateTierApplyIsGoAPIsTiersAndSources(t *testing.T) {
	manual, stripe, other := "manual", "stripe", "self"
	for _, ok := range []TierApply{
		{Tier: "community", Source: TierSourceStripe, IntentSeq: 1},
		{Tier: "team", Source: TierSourceStripe, IntentSeq: 9},
		{Tier: "enterprise", ManagedBy: &manual, Source: TierSourceAdmin, IntentSeq: 2},
		{Tier: "community", ManagedBy: &stripe, Source: TierSourceAdmin, IntentSeq: 3},
	} {
		if err := ValidateTierApply(ok); err != nil {
			t.Errorf("%+v refused: %v", ok, err)
		}
	}
	for name, bad := range map[string]TierApply{
		"unknown tier":             {Tier: "free", Source: TierSourceStripe, IntentSeq: 1},
		"zero sequence":            {Tier: "team", Source: TierSourceStripe, IntentSeq: 0},
		"negative sequence":        {Tier: "team", Source: TierSourceStripe, IntentSeq: -1},
		"unknown source":           {Tier: "team", Source: "webhook", IntentSeq: 1},
		"stripe with managed_by":   {Tier: "team", ManagedBy: &manual, Source: TierSourceStripe, IntentSeq: 1},
		"admin without managed_by": {Tier: "team", Source: TierSourceAdmin, IntentSeq: 1},
		"admin, unknown managed":   {Tier: "team", ManagedBy: &other, Source: TierSourceAdmin, IntentSeq: 1},
	} {
		if err := ValidateTierApply(bad); !errors.Is(err, ErrTierInvalid) {
			t.Errorf("%s accepted: %v", name, err)
		}
	}
}

// A bad admin patch, a missing authorizer and a bad tier apply are refused before the commit.
func TestAdminWritesRefuseBeforeTheCommit(t *testing.T) {
	s := newTestStore(refuseCommit(t))
	ctx := context.Background()
	empty := ""
	if _, _, err := s.UpdateAdminAuthorized(ctx, uuid.New(), AdminPatch{Name: &empty}, nil, Actor{}, allowAll); !errors.Is(err, ErrProfileNameInvalid) {
		t.Errorf("empty name: %v", err)
	}
	if _, _, err := s.UpdateAdminAuthorized(ctx, uuid.New(), AdminPatch{Settings: []byte(`{}`)}, nil, Actor{}, nil); !errors.Is(err, ErrDenied) {
		t.Errorf("nil authz: %v", err)
	}
	if _, _, err := s.UpdateAdminAuthorized(ctx, uuid.New(), AdminPatch{}, nil, Actor{}, allowAll); !errors.Is(err, ErrProfileEmpty) {
		t.Errorf("no field: %v", err)
	}
	if _, _, _, err := s.ApplyTier(ctx, uuid.New(), TierApply{Tier: "free", Source: TierSourceStripe, IntentSeq: 1}, Actor{}); !errors.Is(err, ErrTierInvalid) {
		t.Errorf("bad tier: %v", err)
	}
}

// The commits carry the organization.updated event and the audit row of the verb; the admin audit row names the fields
// the request named. Both pass the closed vocabulary audit.Commit applies.
func TestAdminWritesCommitTheirAuditRowAndEvent(t *testing.T) {
	var got []audit.Mutation
	s := newTestStore(func(_ context.Context, m audit.Mutation) error {
		got = append(got, m)
		return audit.ErrNoStateChange
	})
	ctx := context.Background()
	id := uuid.New()
	name := "n"
	if _, changed, err := s.UpdateAdminAuthorized(ctx, id, AdminPatch{Name: &name, Settings: []byte(`{"k": 1}`)}, nil, Actor{}, allowAll); err != nil || changed {
		t.Fatalf("admin: %v, %v", changed, err)
	}
	if _, applied, changed, err := s.ApplyTier(ctx, id, TierApply{Tier: "team", Source: TierSourceStripe, IntentSeq: 1}, Actor{}); err != nil || applied || changed {
		t.Fatalf("tier: %v, %v, %v", applied, changed, err)
	}
	if len(got) != 2 {
		t.Fatalf("%d commits, want 2", len(got))
	}
	for i, want := range []string{"auth.organization.admin_updated", "auth.organization.tier_applied"} {
		m := got[i]
		if m.Audit.EventType != want || len(m.Events) != 1 || m.Events[0].EventType != "organization.updated" || len(m.Events[0].Change) != 0 {
			t.Errorf("commit %d: audit %q, events %+v", i, m.Audit.EventType, m.Events)
		}
		if m.Audit.OrganizationID == nil || *m.Audit.OrganizationID != id.String() {
			t.Errorf("commit %d: organization %v", i, m.Audit.OrganizationID)
		}
		if err := audit.ValidateAttributes(m.Audit.Attributes); err != nil {
			t.Errorf("commit %d: %v", i, err)
		}
	}
	if fields, _ := got[0].Audit.Attributes["changed_fields"].([]string); !slices.Equal(fields, []string{"display_name", "settings"}) {
		t.Errorf("admin changed_fields = %v, want [display_name settings]", got[0].Audit.Attributes["changed_fields"])
	}
	// The tier row names what changed; both columns pass the vocabulary.
	ev := got[1].Audit
	ev.Attributes["changed_fields"] = tierFields(StoredTier{Tier: "team", ManagedBy: "stripe"}, StoredTier{Tier: "enterprise", ManagedBy: "manual"})
	if err := audit.ValidateAttributes(ev.Attributes); err != nil {
		t.Errorf("tier changed_fields: %v", err)
	}
}

// With the switch off, the public is_active write is nothing: it never reaches the transaction.
func TestPublicActiveWriteIsNothingWhileTheSwitchIsOff(t *testing.T) {
	s := newTestStore(refuseCommit(t))
	if err := s.ApplyPublicInactive(context.Background(), audit.TxOps{}, uuid.New()); err != nil {
		t.Fatalf("switch off: %v", err)
	}
	if err := s.applyPublicActive(context.Background(), audit.TxOps{}, uuid.New(), true); err != nil {
		t.Fatalf("switch off, reactivate: %v", err)
	}
}

func TestTierInvalidIsTheInvalidOutcome(t *testing.T) {
	if got := outcomeLabel(ErrTierInvalid); got != "invalid" {
		t.Errorf("outcomeLabel = %q", got)
	}
}
