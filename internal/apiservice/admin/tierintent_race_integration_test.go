//go:build integration

package admin

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/tierauth"
)

// afterStateRead is a pgDB whose transactions run hook once, right after the statement that reads the organization's
// effective tier state (tierintent.Begin's stateSQL) has been read: the delivery commits its work after the writer's
// read of the intents (it takes no advisory lock: deliver.go oldestSQL is FOR UPDATE SKIP LOCKED on the intent rows).
type afterStateRead struct {
	pgDB
	once sync.Once
	ran  bool
	hook func()
}

func (b *afterStateRead) run() {
	b.once.Do(func() {
		b.hook()
		b.ran = true
	})
}

func (b *afterStateRead) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := b.pgDB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &afterStateReadTx{Tx: tx, b: b}, nil
}

type afterStateReadTx struct {
	pgx.Tx
	b *afterStateRead
}

func (t *afterStateReadTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	row := t.Tx.QueryRow(ctx, sql, args...)
	if strings.HasPrefix(strings.TrimSpace(sql), "SELECT o.managed_by, o.tier") {
		return &afterRead{Row: row, run: t.b.run}
	}
	return row
}

type afterRead struct {
	pgx.Row
	run func()
}

func (r *afterRead) Scan(dest ...any) error {
	err := r.Row.Scan(dest...)
	r.run()
	return err
}

// A repeated tier PATCH that matches the organization's pending intent answers for that intent. The delivery commits a
// permanent refusal of it after the PATCH read the effective state. The intent the PATCH matched is dead-lettered, so
// the PATCH owes errTierNotApplied (503), not the stored row (200).
func TestRepeatedAdminTierPatchOwesNotAppliedWhenTheMatchedIntentIsDeadLetteredAfterItsStateRead(t *testing.T) {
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
	racing := &afterStateRead{pgDB: env.Admin, hook: func() {
		if _, err := env.Admin.Exec(ctx, `UPDATE organization_tier_intents SET dead_lettered_at = now(), attempts = attempts + 1, next_attempt_at = NULL,
			last_error_class = 'refused_400' WHERE org_id = $1 AND intent_seq = 1`, org); err != nil {
			t.Error(err)
		}
	}}
	got, err := (pgStore{Pool: racing, Now: now}).updateOrganizationTier(ctx, org, &tier, delivery)
	if !racing.ran {
		t.Fatal("the state read did not run: the cell does not exercise the window after it")
	}
	if err != errTierNotApplied {
		t.Fatalf("repeated PATCH whose matched intent was dead-lettered after the state read: %+v, %v; want errTierNotApplied", got, err)
	}
}
