package org

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/audit"
)

// go-api's organization name rule: 1 to 255 code points, taken as given (no strip, unlike the auth name rule).
func TestValidateProfileNameIsGoAPIsRule(t *testing.T) {
	for _, ok := range []string{"a", "  padded  ", strings.Repeat("é", 255), strings.Repeat("x", 101)} {
		if err := ValidateProfileName(ok); err != nil {
			t.Errorf("%q (%d) refused: %v", ok, len([]rune(ok)), err)
		}
	}
	for _, bad := range []string{"", strings.Repeat("é", 256)} {
		if err := ValidateProfileName(bad); !errors.Is(err, ErrProfileNameInvalid) {
			t.Errorf("%d code points accepted: %v", len([]rune(bad)), err)
		}
	}
}

func refuseCommit(t *testing.T) func(context.Context, audit.Mutation) error {
	return func(context.Context, audit.Mutation) error {
		t.Fatal("the commit ran")
		return nil
	}
}

// A bad name or a missing authorizer is refused before the commit.
func TestProfileWritesRefuseBeforeTheCommit(t *testing.T) {
	s := newTestStore(refuseCommit(t))
	empty := ""
	if _, _, err := s.UpdateProfileAuthorized(context.Background(), uuid.New(), Profile{Name: &empty}, nil, Actor{}, allowAll); !errors.Is(err, ErrProfileNameInvalid) {
		t.Errorf("empty name: %v", err)
	}
	name := "ok"
	if _, _, err := s.UpdateProfileAuthorized(context.Background(), uuid.New(), Profile{Name: &name}, nil, Actor{}, nil); !errors.Is(err, ErrDenied) {
		t.Errorf("nil authz: %v", err)
	}
	if _, _, err := s.UpdateProfileAuthorized(context.Background(), uuid.New(), Profile{}, nil, Actor{}, allowAll); !errors.Is(err, ErrProfileEmpty) {
		t.Errorf("no field: %v", err)
	}
	if _, _, err := s.SkipOnboardingIntegrationAuthorized(context.Background(), uuid.New(), Actor{}, nil); !errors.Is(err, ErrDenied) {
		t.Errorf("skip, nil authz: %v", err)
	}
}

// The commit carries the organization.updated event and the audit row of the verb; the profile audit row names the fields
// the request named.
func TestProfileWritesCommitTheirAuditRowAndEvent(t *testing.T) {
	var got []audit.Mutation
	s := newTestStore(func(_ context.Context, m audit.Mutation) error {
		got = append(got, m)
		return audit.ErrNoStateChange
	})
	id := uuid.New()
	description := "d"
	name := "n"
	if _, changed, err := s.UpdateProfileAuthorized(context.Background(), id, Profile{Name: &name, Description: &description}, nil, Actor{}, allowAll); err != nil || changed {
		t.Fatalf("profile: %v, %v", changed, err)
	}
	if _, _, err := s.SkipOnboardingIntegrationAuthorized(context.Background(), id, Actor{}, allowAll); !errors.Is(err, ErrNotFound) {
		t.Fatalf("skip with no row read: %v, want ErrNotFound", err)
	}
	if len(got) != 2 {
		t.Fatalf("%d commits, want 2", len(got))
	}
	want := []struct{ audit, event string }{
		{"auth.organization.profile_updated", "organization.updated"},
		{"auth.organization.onboarding_integration_skipped", "organization.updated"},
	}
	for i, m := range got {
		if m.Audit.EventType != want[i].audit || len(m.Events) != 1 || m.Events[0].EventType != want[i].event ||
			m.Events[0].AggregateType != "organization" || len(m.Events[0].Change) != 0 {
			t.Errorf("commit %d: audit %q, events %+v", i, m.Audit.EventType, m.Events)
		}
		if m.Audit.OrganizationID == nil || *m.Audit.OrganizationID != id.String() {
			t.Errorf("commit %d: organization %v", i, m.Audit.OrganizationID)
		}
		// The audit attributes pass the closed vocabulary audit.Commit applies (changed_fields included).
		if err := audit.ValidateAttributes(m.Audit.Attributes); err != nil {
			t.Errorf("commit %d: %v", i, err)
		}
	}
	if fields, _ := got[0].Audit.Attributes["changed_fields"].([]string); !slices.Equal(fields, []string{"display_name", "description"}) {
		t.Errorf("profile changed_fields = %v, want [display_name description]", got[0].Audit.Attributes["changed_fields"])
	}
}

func TestProfileNameInvalidIsTheInvalidOutcome(t *testing.T) {
	if got := outcomeLabel(ErrProfileNameInvalid); got != "invalid" {
		t.Errorf("outcomeLabel = %q", got)
	}
}
