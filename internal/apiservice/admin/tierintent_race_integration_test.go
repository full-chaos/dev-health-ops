//go:build integration

package admin

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/tierauth"
)

// betweenReads is a pgDB whose transactions run hook once, right before the statement that reads the organization's
// newest pending intent (tierintent.NewestPending): the window between the writer's two reads under Read Committed.
type betweenReads struct {
	pgDB
	once sync.Once
	ran  bool
	hook func()
}

func (b *betweenReads) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := b.pgDB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &betweenReadsTx{Tx: tx, b: b}, nil
}

type betweenReadsTx struct {
	pgx.Tx
	b *betweenReads
}

func (t *betweenReadsTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if strings.HasPrefix(strings.TrimSpace(sql), "SELECT COALESCE(max(intent_seq), 0) FROM organization_tier_intents") {
		t.b.once.Do(func() {
			t.b.hook()
			t.b.ran = true
		})
	}
	return t.Tx.QueryRow(ctx, sql, args...)
}

// A repeated tier PATCH that matches the organization's pending intent answers for that intent. The delivery commits
// a permanent refusal of it after the PATCH read the effective state and before it reads the newest pending intent
// (the delivery takes no advisory lock: deliver.go oldestSQL is FOR UPDATE SKIP LOCKED on the intent rows only). The
// intent the PATCH matched is dead-lettered, so the PATCH owes errTierNotApplied (503), not the stored row (200).
func TestRepeatedAdminTierPatchOwesNotAppliedWhenTheMatchedIntentIsDeadLetteredBetweenItsReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := tierauth.Start(ctx, t)
	applier := &tierauth.Applier{Env: env}
	delivery := tierintent.NewDeliverer(env.Admin, applier, nil)
	now := func() time.Time { return time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC) }
	stripe := "stripe"
	org := tierOrg(ctx, t, env, "team", &stripe)
	tier := "enterprise"
	applier.Set(true, 0)
	if got, err := (pgStore{Pool: env.Admin, Now: now}).updateOrganizationTier(ctx, org, &tier, delivery); err != nil || got == nil || got.Tier != "team" {
		t.Fatalf("first PATCH with auth down: %+v, %v; want the stored (old) tier and no error", got, err)
	}
	racing := &betweenReads{pgDB: env.Admin, hook: func() {
		if _, err := env.Admin.Exec(ctx, `UPDATE organization_tier_intents SET dead_lettered_at = now(), attempts = attempts + 1, next_attempt_at = NULL,
			last_error_class = 'refused_400' WHERE org_id = $1 AND intent_seq = 1`, org); err != nil {
			t.Error(err)
		}
	}}
	got, err := (pgStore{Pool: racing, Now: now}).updateOrganizationTier(ctx, org, &tier, delivery)
	if !racing.ran {
		t.Fatal("the newest-pending read did not run: the cell does not exercise the window between the two reads")
	}
	if err != errTierNotApplied {
		t.Fatalf("repeated PATCH whose matched intent was dead-lettered between the reads: %+v, %v; want errTierNotApplied", got, err)
	}
}

// laterIntent runs before once, right before the PATCH's own delivery starts.
type laterIntent struct {
	inner  *tierintent.Deliverer
	before func()
	once   sync.Once
	ran    bool
}

func (l *laterIntent) Deliver(ctx context.Context, org uuid.UUID, seq int64) (tierintent.Outcome, error) {
	l.once.Do(func() {
		l.before()
		l.ran = true
	})
	return l.inner.Deliver(ctx, org, seq)
}

// A PATCH answers for the intent it recorded. Another admin PATCH commits a later intent before the first PATCH's
// delivery starts; the delivery drains both (deliver.go DeliverOrg sends every undelivered intent oldest first) and
// the first PATCH reads the row after (orgstore.go updateOrganizationTier), so it answers with the later intent's tier.
func TestAppliedAdminTierPatchAnswersForItsOwnIntentNotALaterOne(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := tierauth.Start(ctx, t)
	applier := &tierauth.Applier{Env: env}
	store := pgStore{Pool: env.Admin, Now: func() time.Time { return time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC) }}
	stripe := "stripe"
	org := tierOrg(ctx, t, env, "team", &stripe)
	later := &laterIntent{inner: tierintent.NewDeliverer(env.Admin, applier, nil)}
	later.before = func() {
		if seq, found, err := store.recordAdminTierIntent(ctx, org, "team"); err != nil || !found || seq != 2 {
			t.Errorf("the later PATCH: seq %d, found %v, err %v; want seq 2", seq, found, err)
		}
	}
	tier := "enterprise"
	got, err := store.updateOrganizationTier(ctx, org, &tier, later)
	if !later.ran {
		t.Fatal("the later intent was not committed before the delivery: the cell does not exercise the drain")
	}
	if err != nil || got == nil {
		t.Fatalf("first PATCH: %+v, %v; want 200", got, err)
	}
	if final, _ := env.Tier(ctx, t, org); final != "team" {
		t.Fatalf("stored tier %q after both intents applied; want team (the later intent)", final)
	}
	if got.Tier != "enterprise" {
		t.Errorf("first PATCH answered tier %q; want enterprise, the intent it recorded and saw applied (not the later intent's tier)", got.Tier)
	}
}
