//go:build integration

package authschema

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func (e *publicReadsEnv) applyOrgWrites(t *testing.T, ctx context.Context, on bool, ack string) error {
	t.Helper()
	options := e.options(&bytes.Buffer{})
	options.OrgWritesOwned = on
	options.AcknowledgeNarrowing = ack
	_, err := Apply(ctx, e.migration, options)
	return err
}

func (e *publicReadsEnv) orgWritesPostureClean(t *testing.T, ctx context.Context, on bool) {
	t.Helper()
	options := e.options(&bytes.Buffer{})
	options.OrgWritesOwned = on
	conn, err := e.migration.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found, err := VerifyRuntimePosture(ctx, conn.Conn(), options)
	conn.Release()
	if err != nil {
		t.Fatalf("VerifyRuntimePosture: %v", err)
	}
	if len(found) > 0 {
		t.Fatalf("posture (organization writes owned %v) is not clean:\n%s", on, describe(found))
	}
}

// With the switch on the runtime role holds exactly OrganizationWriteGrants on public.organizations beside the public
// reads, the posture is clean, the profile and onboarding writes are allowed and every other column write is refused;
// off, it holds no UPDATE there. Turning it off again is a narrowing that needs the acknowledgement.
func TestOrganizationWriteGrantIsExactlyTheDeclaredColumnsWithTheSwitchOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	env := newPublicReadsFixture(t, ctx)
	g := OrganizationWriteGrants()
	sorted := func(a []string) []string { out := slices.Clone(a); slices.Sort(out); return out }
	union := func(a, b []string) []string {
		out := slices.Clone(a)
		for _, v := range b {
			if !slices.Contains(out, v) {
				out = append(out, v)
			}
		}
		slices.Sort(out)
		return out
	}

	if err := env.applyOrgWrites(t, ctx, false, ""); err != nil {
		t.Fatalf("Apply, switch off: %v", err)
	}
	env.orgWritesPostureClean(t, ctx, false)
	if got := env.heldColumns(t, ctx, g.Table, "UPDATE"); len(got) != 0 {
		t.Errorf("switch off: UPDATE held on %v", got)
	}

	if err := env.applyOrgWrites(t, ctx, true, ""); err != nil {
		t.Fatalf("Apply, switch on: %v", err)
	}
	env.orgWritesPostureClean(t, ctx, true)
	if got := env.heldColumns(t, ctx, g.Table, "UPDATE"); !slices.Equal(got, sorted(g.Update)) {
		t.Errorf("UPDATE columns %v, want %v", got, sorted(g.Update))
	}
	if got, want := env.heldColumns(t, ctx, g.Table, "SELECT"), union(publicReadOracle[g.Table], g.Select); !slices.Equal(got, want) {
		t.Errorf("SELECT columns %v, want %v", got, want)
	}
	for _, privilege := range []string{"INSERT", "UPDATE", "DELETE", "TRUNCATE", "TRIGGER", "REFERENCES"} {
		if env.tablePrivilege(t, ctx, g.Table, privilege) {
			t.Errorf("switch on: table-level %s held", privilege)
		}
	}
	for name, statement := range map[string]string{
		"profile":    `UPDATE public.organizations SET name = name, description = description, updated_at = now() WHERE false`,
		"onboarding": `UPDATE public.organizations SET onboarding_integration_skipped_at = now(), updated_at = now() WHERE false`,
		"lock":       `SELECT name, description, onboarding_integration_skipped_at FROM public.organizations WHERE false FOR UPDATE`,
		"admin":      `UPDATE public.organizations SET settings = settings, updated_at = now() WHERE false`,
		"tier":       `UPDATE public.organizations SET tier = tier, managed_by = managed_by, updated_at = now() WHERE false`,
		"is_active":  `UPDATE public.organizations SET is_active = is_active, updated_at = now() WHERE false`,
	} {
		if err := env.runtimeStatement(ctx, statement); err != nil {
			t.Errorf("switch on: %s by the runtime role: %v", name, err)
		}
	}
	for _, column := range []string{"id", "slug", "stripe_customer_id", "created_at"} {
		statement := `UPDATE public.organizations SET ` + column + ` = ` + column + ` WHERE false`
		if err := env.runtimeStatement(ctx, statement); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Errorf("switch on: UPDATE %s by the runtime role: err = %v, want permission denied", column, err)
		}
	}

	err := env.applyOrgWrites(t, ctx, false, "")
	if !errors.Is(err, ErrRuntimeGrantsNarrowed) {
		t.Fatalf("switch off again without the acknowledgement: err = %v, want ErrRuntimeGrantsNarrowed", err)
	}
	if got := env.heldColumns(t, ctx, g.Table, "UPDATE"); !slices.Equal(got, sorted(g.Update)) {
		t.Errorf("the refused narrowing took UPDATE away: %v", got)
	}
	if err := env.applyOrgWrites(t, ctx, false, narrowingDigestOf(t, err)); err != nil {
		t.Fatalf("switch off with the acknowledgement: %v", err)
	}
	env.orgWritesPostureClean(t, ctx, false)
	if got := env.heldColumns(t, ctx, g.Table, "UPDATE"); len(got) != 0 {
		t.Errorf("after the acknowledged narrowing UPDATE is held on %v", got)
	}
}

// Without a granted column the posture names it.
func TestAMissingOrganizationWriteGrantIsAPostureViolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	env := newPublicReadsFixture(t, ctx)
	if err := env.applyOrgWrites(t, ctx, true, ""); err != nil {
		t.Fatal(err)
	}
	options := env.options(&bytes.Buffer{})
	options.OrgWritesOwned = true
	role := Quote(mustValidatedIdentifier(options.RuntimeRole))
	named := func(object, privilege string) bool {
		conn, err := env.migration.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		found, err := VerifyRuntimePosture(ctx, conn.Conn(), options)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range found {
			if v.Object == object && v.Privilege == privilege && strings.Contains(v.Detail, "missing grant") {
				return true
			}
		}
		return false
	}
	for statement, want := range map[string][2]string{
		`REVOKE UPDATE (description) ON public.organizations FROM ` + role:                       {"organizations.description", "UPDATE"},
		`REVOKE SELECT (onboarding_integration_skipped_at) ON public.organizations FROM ` + role: {"organizations.onboarding_integration_skipped_at", "SELECT"},
	} {
		if _, err := env.migration.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
		if !named(want[0], want[1]) {
			t.Errorf("after %q the posture does not name the missing %s %s", statement, want[1], want[0])
		}
	}
}

// The deferred flip-back keeps the organization write grants like the users-owned ones: the old pods still serve.
func TestTheDeferredFlipBackKeepsTheOrganizationWriteGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	env := newPublicReadsFixture(t, ctx)
	if err := env.applyOrgWrites(t, ctx, true, ""); err != nil {
		t.Fatal(err)
	}
	err := env.applyOrgWrites(t, ctx, false, "")
	if !errors.Is(err, ErrRuntimeGrantsNarrowed) {
		t.Fatalf("switch off without the acknowledgement: err = %v, want ErrRuntimeGrantsNarrowed", err)
	}
	options := env.options(&bytes.Buffer{})
	options.DeferNarrowing = true
	options.AcknowledgeNarrowing = narrowingDigestOf(t, err)
	if _, err := Apply(ctx, env.migration, options); err != nil {
		t.Fatalf("deferred flip-back with the acknowledgement: %v", err)
	}
	g := OrganizationWriteGrants()
	if got, want := env.heldColumns(t, ctx, g.Table, "UPDATE"), func() []string { out := slices.Clone(g.Update); slices.Sort(out); return out }(); !slices.Equal(got, want) {
		t.Errorf("after the deferred flip-back UPDATE columns %v, want %v kept", got, want)
	}
}
