//go:build integration

package admin

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/tierauth"
)

func tierRowWithout(t *testing.T, row string, drop ...string) string {
	t.Helper()
	header, values, ok := strings.Cut(row, "\n")
	if !ok {
		return row
	}
	columns, parts := strings.Split(header, "|"), strings.Split(values, "|")
	var kept []string
	for i, c := range columns {
		dropped := false
		for _, d := range drop {
			dropped = dropped || c == d
		}
		if !dropped && i < len(parts) {
			kept = append(kept, c+"="+parts[i])
		}
	}
	return strings.Join(kept, "|")
}

func tierColumn(row, name string) string {
	header, values, _ := strings.Cut(row, "\n")
	columns, parts := strings.Split(header, "|"), strings.Split(values, "|")
	for i, c := range columns {
		if c == name && i < len(parts) {
			return parts[i]
		}
	}
	return "<no column>"
}

// Differential for the admin PATCH's tier (W8): per class, today's write (switch off) and the admin intent delivered
// through auth-service (switch on) leave the same organizations row (every column but the keys and the name;
// updated_at moved on both or on neither) and the same org_licenses row (every column but the keys; updated_at moved on both or on neither). A PATCH that repeats the tier and managed_by is no class here: today's
// write still moves updated_at, the owned path writes nothing (as since CHAOS-14896). An intent auth refuses answers
// errTierNotApplied; with auth down the answer is the stored row.
func TestDifferentialAdminTierWriteSwitchOffVersusOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := tierauth.Start(ctx, t)
	applier := &tierauth.Applier{Env: env}
	delivery := tierintent.NewDeliverer(env.Admin, applier, nil)
	clock := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	store := pgStore{Pool: env.Admin, Now: func() time.Time { return clock }}
	manual, stripe := "manual", "stripe"
	for _, c := range []struct {
		name, tier, seedTier string
		seedManaged          *string
		license              bool
	}{
		{"admin tier change", "enterprise", "team", &stripe, true},
		{"admin same tier, managed_by moves", "team", "team", &stripe, true},
		{"admin to community", "community", "enterprise", &manual, true},
		{"admin tier change, no license row", "enterprise", "community", &stripe, false},
	} {
		off, on := tierOrg(ctx, t, env, c.seedTier, c.seedManaged), tierOrg(ctx, t, env, c.seedTier, c.seedManaged)
		if c.license {
			env.License(ctx, t, off, c.seedTier, "stripe")
			env.License(ctx, t, on, c.seedTier, "stripe")
		}
		beforeOff, beforeOn := env.Row(ctx, t, "organizations", "id", off), env.Row(ctx, t, "organizations", "id", on)
		licenseBeforeOff, licenseBeforeOn := env.Row(ctx, t, "org_licenses", "org_id", off), env.Row(ctx, t, "org_licenses", "org_id", on)
		tier := c.tier
		if _, err := store.updateOrganization(ctx, off, orgUpdate{Tier: &tier}, nil); err != nil {
			t.Fatalf("%s: off: %v", c.name, err)
		}
		if got, err := store.updateOrganizationTier(ctx, on, &tier, delivery); err != nil || got == nil || got.Tier != tier {
			t.Fatalf("%s: on: %+v, %v; want the applied tier in the answer", c.name, got, err)
		}
		afterOff, afterOn := env.Row(ctx, t, "organizations", "id", off), env.Row(ctx, t, "organizations", "id", on)
		keys := []string{"id", "slug", "name", "created_at", "updated_at"}
		if a, b := tierRowWithout(t, afterOff, keys...), tierRowWithout(t, afterOn, keys...); a != b {
			t.Errorf("%s: organizations differ:\noff %s\non  %s", c.name, a, b)
		}
		if movedOff, movedOn := tierColumn(afterOff, "updated_at") != tierColumn(beforeOff, "updated_at"),
			tierColumn(afterOn, "updated_at") != tierColumn(beforeOn, "updated_at"); movedOff != movedOn {
			t.Errorf("%s: updated_at moved off %v, on %v", c.name, movedOff, movedOn)
		}
		licenseKeys := []string{"id", "org_id", "created_at", "updated_at"}
		licenseOff, licenseOn := env.Row(ctx, t, "org_licenses", "org_id", off), env.Row(ctx, t, "org_licenses", "org_id", on)
		if a, b := tierRowWithout(t, licenseOff, licenseKeys...), tierRowWithout(t, licenseOn, licenseKeys...); a != b {
			t.Errorf("%s: org_licenses differ:\noff %s\non  %s", c.name, a, b)
		}
		if movedOff, movedOn := tierColumn(licenseOff, "updated_at") != tierColumn(licenseBeforeOff, "updated_at"),
			tierColumn(licenseOn, "updated_at") != tierColumn(licenseBeforeOn, "updated_at"); movedOff != movedOn {
			t.Errorf("%s: org_licenses updated_at moved off %v, on %v", c.name, movedOff, movedOn)
		}
	}
	refused := tierOrg(ctx, t, env, "team", &stripe)
	applier.Set(false, 400)
	tier := "enterprise"
	if _, err := store.updateOrganizationTier(ctx, refused, &tier, delivery); err != errTierNotApplied {
		t.Fatalf("a refused intent: err %v, want errTierNotApplied", err)
	}
	applier.Set(true, 0)
	if got, err := store.updateOrganizationTier(ctx, tierOrg(ctx, t, env, "team", &stripe), &tier, delivery); err != nil || got == nil || got.Tier != "team" {
		t.Fatalf("auth down: %+v, %v; want the stored (old) tier and no error", got, err)
	}
}

// tierOrg births an organization in auth and gives it go-api's row with tier and managedBy.
func tierOrg(ctx context.Context, t *testing.T, env *tierauth.Env, tier string, managedBy *string) uuid.UUID {
	t.Helper()
	id, slug := env.AuthOrg(ctx, t)
	if _, err := env.Admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
		VALUES ($1, $2, $2, $3, $4, true, now() - interval '1 day', now() - interval '1 day')`, id, slug, tier, managedBy); err != nil {
		t.Fatal(err)
	}
	return id
}

// An intent auth refuses dead-letters, and every later PATCH of the organization answers errTierNotApplied while it
// waits behind it, also the repeat of a tier that already has its intent recorded (the third PATCH records nothing).
func TestRepeatedAdminTierPatchBehindADeadLetterAnswersNotApplied(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := tierauth.Start(ctx, t)
	applier := &tierauth.Applier{Env: env}
	delivery := tierintent.NewDeliverer(env.Admin, applier, nil)
	store := pgStore{Pool: env.Admin, Now: func() time.Time { return time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC) }}
	stripe := "stripe"
	org := tierOrg(ctx, t, env, "team", &stripe)
	applier.Set(false, 400)
	tier := "enterprise"
	for i := 1; i <= 3; i++ {
		if got, err := store.updateOrganizationTier(ctx, org, &tier, delivery); err != errTierNotApplied {
			t.Fatalf("PATCH %d behind a dead letter: %+v, %v; want errTierNotApplied", i, got, err)
		}
	}
	intents := tierauth.Intents(ctx, t, env.Admin, org)
	if len(intents) != 2 || !intents[0].Dead || intents[1].Dead || intents[1].Delivered {
		t.Fatalf("intents %+v, want two: the first dead-lettered, the second waiting", intents)
	}
}

// Control: with every intent delivered, a repeated PATCH answers 200 with the applied tier and records nothing.
func TestRepeatedAdminTierPatchWithADeliveredIntentAnswersAsToday(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := tierauth.Start(ctx, t)
	applier := &tierauth.Applier{Env: env}
	delivery := tierintent.NewDeliverer(env.Admin, applier, nil)
	store := pgStore{Pool: env.Admin, Now: func() time.Time { return time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC) }}
	stripe := "stripe"
	org := tierOrg(ctx, t, env, "team", &stripe)
	tier := "enterprise"
	for i := 1; i <= 2; i++ {
		if got, err := store.updateOrganizationTier(ctx, org, &tier, delivery); err != nil || got == nil || got.Tier != tier {
			t.Fatalf("PATCH %d: %+v, %v; want 200 with the applied tier", i, got, err)
		}
	}
	if intents := tierauth.Intents(ctx, t, env.Admin, org); len(intents) != 1 || !intents[0].Delivered {
		t.Fatalf("intents %+v, want one delivered", intents)
	}
}
