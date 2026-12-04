//go:build integration

package org

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// switchedStore is a store over the writes env's runtime role with AUTH_ORG_WRITES_OWNED on: suspend, reactivate and
// deprovision also write go-api's is_active.
func switchedStore(t *testing.T, e *writesEnv) *Store {
	t.Helper()
	store, err := New(Config{Pool: e.runtime, Schema: authSchema(t), OrgWritesOwned: true})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func authSchema(t *testing.T) authschema.ValidatedIdentifier {
	t.Helper()
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	return schema
}

func intentSeqOf(t *testing.T, ctx context.Context, admin *pgxpool.Pool, id uuid.UUID) *int64 {
	t.Helper()
	var seq *int64
	if err := admin.QueryRow(ctx, `SELECT tier_intent_seq FROM auth.organizations WHERE id = $1`, id).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	return seq
}

// An admin write changes go-api's name, description and settings, and only them and updated_at, in one commit with the
// audit row and a revision bump. The settings text is stored as given (go-api's encoding).
func TestUpdateAdminWritesOnlyNameDescriptionSettingsAndUpdatedAt(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	before, rev := readPublic(t, ctx, e.admin, id), revisionOf(t, ctx, e.admin, id)
	settings := []byte(`{"b":1,"a":[1,2.5,"é"]}`)
	stored, changed, err := e.store.UpdateAdminAuthorized(ctx, id, AdminPatch{Name: ptr("After"), Description: ptr("New"), Settings: settings}, nil, Actor{}, allow)
	if err != nil || !changed || stored.Name != "After" || stored.Settings != string(settings) {
		t.Fatalf("UpdateAdminAuthorized = %+v, %v, %v", stored, changed, err)
	}
	after := readPublic(t, ctx, e.admin, id)
	if after.name != "After" || after.description == nil || *after.description != "New" || after.settings != string(settings) || !after.updated.After(before.updated) {
		t.Fatalf("public row after the write = %+v", after)
	}
	after.name, after.description, after.settings, after.updated = before.name, before.description, before.settings, before.updated
	if after.key() != before.key() {
		t.Fatalf("a column beside name, description, settings and updated_at changed:\nbefore %+v\nafter  %+v", before, after)
	}
	if got := revisionOf(t, ctx, e.admin, id); got != rev+1 {
		t.Errorf("revision = %d, want %d", got, rev+1)
	}
	if n := auditRows(t, ctx, e.admin, id, "auth.organization.admin_updated"); n != 1 {
		t.Errorf("admin audit rows = %d, want 1", n)
	}
	// A write of the stored values changes nothing and writes nothing.
	if _, changed, err := e.store.UpdateAdminAuthorized(ctx, id, AdminPatch{Settings: settings}, nil, Actor{}, allow); err != nil || changed {
		t.Fatalf("no-op: %v, %v", changed, err)
	}
	if n := auditRows(t, ctx, e.admin, id, "auth.organization.admin_updated"); n != 1 {
		t.Errorf("admin audit rows = %d after a no-op, want 1", n)
	}
	if _, _, err := e.store.UpdateAdminAuthorized(ctx, id, AdminPatch{Name: ptr("X")}, nil, Actor{}, deny); !errors.Is(err, ErrDenied) {
		t.Errorf("denied: err = %v", err)
	}
}

// A Stripe apply writes the tier only, and keeps the tier of an organization managed manually (go-api's webhook rule);
// an admin apply writes tier and managed_by. Every newer intent records its sequence.
func TestApplyTierFollowsGoAPIsSourceRules(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin) // tier team, managed manually
	before := readPublic(t, ctx, e.admin, id)
	stored, applied, changed, err := e.store.ApplyTier(ctx, id, TierApply{Tier: "enterprise", Source: TierSourceStripe, IntentSeq: 1}, Actor{})
	if err != nil || !applied || changed || stored.Tier != "team" || stored.ManagedBy != "manual" || stored.IntentSeq != 1 {
		t.Fatalf("stripe on a manual organization = %+v, %v, %v, %v", stored, applied, changed, err)
	}
	if got := readPublic(t, ctx, e.admin, id); got.key() != before.key() {
		t.Fatalf("a Stripe apply changed a manual organization: %+v", got)
	}
	stripe := "stripe"
	if stored, applied, changed, err = e.store.ApplyTier(ctx, id, TierApply{Tier: "community", ManagedBy: &stripe, Source: TierSourceAdmin, IntentSeq: 2}, Actor{}); err != nil ||
		!applied || !changed || stored.Tier != "community" || stored.ManagedBy != "stripe" {
		t.Fatalf("admin apply = %+v, %v, %v, %v", stored, applied, changed, err)
	}
	if stored, applied, changed, err = e.store.ApplyTier(ctx, id, TierApply{Tier: "team", Source: TierSourceStripe, IntentSeq: 3}, Actor{}); err != nil ||
		!applied || !changed || stored.Tier != "team" || stored.ManagedBy != "stripe" {
		t.Fatalf("stripe apply = %+v, %v, %v, %v", stored, applied, changed, err)
	}
	after := readPublic(t, ctx, e.admin, id)
	if after.tier != "team" || after.managedBy != "stripe" || !after.updated.After(before.updated) {
		t.Fatalf("public row = %+v", after)
	}
	after.tier, after.managedBy, after.updated = before.tier, before.managedBy, before.updated
	if after.key() != before.key() {
		t.Fatalf("a column beside tier, managed_by and updated_at changed:\nbefore %+v\nafter  %+v", before, after)
	}
	if seq := intentSeqOf(t, ctx, e.admin, id); seq == nil || *seq != 3 {
		t.Fatalf("tier_intent_seq = %v, want 3", seq)
	}
	if n := auditRows(t, ctx, e.admin, id, "auth.organization.tier_applied"); n != 3 {
		t.Errorf("tier audit rows = %d, want 3 (one per newer intent)", n)
	}
}

// An intent at or below the last applied one is stale: applied false, no write, no audit row, no revision bump. A late
// older intent never undoes a newer one.
func TestApplyTierIgnoresAnOlderOrEqualIntent(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	manual := "manual"
	if _, applied, _, err := e.store.ApplyTier(ctx, id, TierApply{Tier: "enterprise", ManagedBy: &manual, Source: TierSourceAdmin, IntentSeq: 5}, Actor{}); err != nil || !applied {
		t.Fatalf("seq 5: %v, %v", applied, err)
	}
	row, rev := readPublic(t, ctx, e.admin, id), revisionOf(t, ctx, e.admin, id)
	for _, seq := range []int64{5, 4, 1} {
		stored, applied, changed, err := e.store.ApplyTier(ctx, id, TierApply{Tier: "community", ManagedBy: &manual, Source: TierSourceAdmin, IntentSeq: seq}, Actor{})
		if err != nil || applied || changed || stored.Tier != "enterprise" || stored.IntentSeq != 5 {
			t.Fatalf("seq %d = %+v, %v, %v, %v; want stale", seq, stored, applied, changed, err)
		}
	}
	if got := readPublic(t, ctx, e.admin, id); got.key() != row.key() {
		t.Errorf("a stale intent changed the row: %+v", got)
	}
	if got := revisionOf(t, ctx, e.admin, id); got != rev {
		t.Errorf("a stale intent bumped the revision: %d -> %d", rev, got)
	}
	if n := auditRows(t, ctx, e.admin, id, "auth.organization.tier_applied"); n != 1 {
		t.Errorf("tier audit rows = %d, want 1", n)
	}
}

// The intent sequence is per organization: an apply on one organization neither moves nor blocks another's.
func TestApplyTierOnOneOrganizationLeavesAnother(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	a, b := bornWithPublic(t, ctx, e.store, e.admin), bornWithPublic(t, ctx, e.store, e.admin)
	stripe := "stripe"
	if _, applied, _, err := e.store.ApplyTier(ctx, a, TierApply{Tier: "enterprise", ManagedBy: &stripe, Source: TierSourceAdmin, IntentSeq: 10}, Actor{}); err != nil || !applied {
		t.Fatalf("a: %v, %v", applied, err)
	}
	if seq := intentSeqOf(t, ctx, e.admin, b); seq != nil {
		t.Fatalf("b's sequence moved: %d", *seq)
	}
	if got := readPublic(t, ctx, e.admin, b); got.tier != "team" {
		t.Fatalf("b's tier moved: %q", got.tier)
	}
	if _, applied, _, err := e.store.ApplyTier(ctx, b, TierApply{Tier: "community", ManagedBy: &stripe, Source: TierSourceAdmin, IntentSeq: 1}, Actor{}); err != nil || !applied {
		t.Fatalf("b, seq 1 after a's 10: %v, %v; want applied", applied, err)
	}
	if _, _, _, err := e.store.ApplyTier(ctx, uuid.New(), TierApply{Tier: "team", Source: TierSourceStripe, IntentSeq: 1}, Actor{}); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown organization: err = %v, want ErrNotFound", err)
	}
}

// With the switch, suspend and reactivate write go-api's is_active (and updated_at) in their commit, and nothing else of
// the public row.
func TestSuspendAndReactivateWritePublicIsActiveWithTheSwitch(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	store := switchedStore(t, e)
	id := bornWithPublic(t, ctx, store, e.admin)
	before := readPublic(t, ctx, e.admin, id)
	if err := store.Suspend(ctx, id, nil, Actor{}); err != nil {
		t.Fatal(err)
	}
	suspended := readPublic(t, ctx, e.admin, id)
	if suspended.active || !suspended.updated.After(before.updated) {
		t.Fatalf("after suspend: %+v", suspended)
	}
	if err := store.Reactivate(ctx, id, nil, Actor{}); err != nil {
		t.Fatal(err)
	}
	after := readPublic(t, ctx, e.admin, id)
	if !after.active {
		t.Fatalf("after reactivate: %+v", after)
	}
	after.updated = before.updated
	if after.key() != before.key() {
		t.Fatalf("a column beside is_active and updated_at changed:\nbefore %+v\nafter  %+v", before, after)
	}
	// A rename never writes is_active, even when the public row disagrees.
	if _, err := e.admin.Exec(ctx, `UPDATE public.organizations SET is_active = false WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if err := store.Rename(ctx, id, "Renamed", nil, Actor{}); err != nil {
		t.Fatal(err)
	}
	if got := readPublic(t, ctx, e.admin, id); got.active {
		t.Fatal("a rename wrote is_active")
	}
}

// Without the switch (the default), suspend and reactivate write auth.organizations only: go-api's row is untouched.
func TestSuspendAndReactivateWriteNoPublicColumnWhileTheSwitchIsOff(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	before := readPublic(t, ctx, e.admin, id)
	if err := e.store.Suspend(ctx, id, nil, Actor{}); err != nil {
		t.Fatal(err)
	}
	if got := readPublic(t, ctx, e.admin, id); got.key() != before.key() {
		t.Fatalf("switch off, suspend changed go-api's row: %+v", got)
	}
	if err := e.store.Reactivate(ctx, id, nil, Actor{}); err != nil {
		t.Fatal(err)
	}
	if got := readPublic(t, ctx, e.admin, id); got.key() != before.key() {
		t.Fatalf("switch off, reactivate changed go-api's row: %+v", got)
	}
}

// With the grant the role may update every organization write column, never the row identity, the Stripe customer or
// the birth stamp; without the switch's grant it cannot update the admin columns, and a store switched on over such a
// role fails its suspend closed (nothing written).
func TestTheGrantIsTheGate(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	for _, column := range []string{"tier", "managed_by", "settings", "is_active", "name", "description", "onboarding_integration_skipped_at"} {
		if _, err := e.runtime.Exec(ctx, fmt.Sprintf(`UPDATE public.organizations SET %s = %s WHERE id = $1`, column, column), id); err != nil {
			t.Errorf("UPDATE %s as the runtime role: %v, want allowed", column, err)
		}
	}
	for _, column := range []string{"slug", "id", "stripe_customer_id", "created_at"} {
		_, err := e.runtime.Exec(ctx, fmt.Sprintf(`UPDATE public.organizations SET %s = %s WHERE id = $1`, column, column), id)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Errorf("UPDATE %s as the runtime role: %v, want 42501", column, err)
		}
	}
	plain := getEnv(t)
	slug := slugFor()
	other, err := plain.store.Create(ctx, CreateInput{Name: "Plain", Slug: slug}, Actor{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plain.admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name, tier, is_active, created_at, updated_at)
VALUES ($1, $2, 'Plain', 'community', true, now(), now())`, other, slug); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if _, _, err = plain.store.UpdateProfileAuthorized(ctx, other, Profile{Name: ptr("X")}, nil, Actor{}, allow); !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Errorf("switch off, profile: err = %v, want 42501", err)
	}
	if _, _, err = plain.store.UpdateAdminAuthorized(ctx, other, AdminPatch{Settings: []byte(`{}`)}, nil, Actor{}, allow); !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Errorf("switch off, admin: err = %v, want 42501", err)
	}
	switched, err := New(Config{Pool: plain.runtime, Schema: authSchema(t), OrgWritesOwned: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := switched.Suspend(ctx, other, nil, Actor{}); !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Errorf("store switched on without the grant, suspend: err = %v, want 42501", err)
	}
	if o, err := plain.store.Get(ctx, other); err != nil || o.Status != StatusActive {
		t.Errorf("the refused suspend wrote auth's row: %+v, %v", o, err)
	}
}

// The intent sequence rides the guarded organizations row: a write outside audit.Commit is refused.
func TestTierIntentSeqIsWrittenOnlyInsideAuditCommit(t *testing.T) {
	e := getWritesEnv(t)
	ctx := context.Background()
	id := bornWithPublic(t, ctx, e.store, e.admin)
	_, err := e.runtime.Exec(ctx, `UPDATE auth.organizations SET tier_intent_seq = 7 WHERE id = $1`, id)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Fatalf("UPDATE tier_intent_seq outside audit.Commit: %v, want 42501", err)
	}
	if seq := intentSeqOf(t, ctx, e.admin, id); seq != nil {
		t.Fatalf("tier_intent_seq = %d after a refused write", *seq)
	}
}
