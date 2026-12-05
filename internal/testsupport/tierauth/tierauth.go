// Package tierauth gives the tier intent integration tests (CHAOS-14911) auth-service's tier apply over one real
// database: the go-api schema, the auth schema, auth's organization store, and organizations born on both sides.
// Applier calls the store's ApplyTier and answers as the tier-apply route classes the store's errors (400, 404
// organization_not_found, 409, else unavailable); it can be taken down or made to refuse.
package tierauth

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/platformroleseam"
)

// Env is one database with both schemas and auth's organization store over the superuser pool.
type Env struct {
	*platformroleseam.Env
	Store *org.Store
	slugs atomic.Int64
}

// Start builds the database.
func Start(ctx context.Context, t testing.TB) *Env {
	t.Helper()
	env := platformroleseam.Start(ctx, t, true)
	store, err := org.New(org.Config{Pool: env.Admin, Schema: env.Schema, OrgWritesOwned: true})
	if err != nil {
		t.Fatal(err)
	}
	return &Env{Env: env, Store: store}
}

// Org births an organization in auth and its go-api row with tier and managedBy (nil: NULL), and returns its id.
func (e *Env) Org(ctx context.Context, t testing.TB, tier string, managedBy *string) uuid.UUID {
	t.Helper()
	slug := fmt.Sprintf("tier-intent-org-%d", e.slugs.Add(1))
	id, err := e.Store.Create(ctx, org.CreateInput{Name: "Tier " + slug, Slug: slug}, org.Actor{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, true, now() - interval '1 day', now() - interval '1 day')`, id, slug, "Tier "+slug, tier, managedBy); err != nil {
		t.Fatal(err)
	}
	return id
}

// License inserts the organization's org_licenses row.
func (e *Env) License(ctx context.Context, t testing.TB, id uuid.UUID, tier, managedBy string) {
	t.Helper()
	if _, err := e.Admin.Exec(ctx, `INSERT INTO org_licenses (id, org_id, tier, is_valid, license_type, managed_by, features_override, limits_override,
		created_at, updated_at) VALUES (gen_random_uuid(), $1, $2, true, 'saas', $3, '{}'::json, '{}'::json, now() - interval '1 day', now() - interval '1 day')`,
		id, tier, managedBy); err != nil {
		t.Fatal(err)
	}
}

// Row is every column of one row as text, in column order ("<null>" for NULL), read from information_schema; "" with
// no row.
func (e *Env) Row(ctx context.Context, t testing.TB, table, keyColumn string, key uuid.UUID) string {
	t.Helper()
	rows, err := e.Admin.Query(ctx, `SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position`, table)
	if err != nil {
		t.Fatal(err)
	}
	columns, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(columns) == 0 {
		t.Fatalf("columns of %s: %v %v", table, columns, err)
	}
	parts := make([]string, len(columns))
	for i, c := range columns {
		parts[i] = fmt.Sprintf("coalesce(%s::text, '<null>')", pgx.Identifier{c}.Sanitize())
	}
	var text string
	err = e.Admin.QueryRow(ctx, `SELECT `+strings.Join(parts, ` || '|' || `)+` FROM public.`+pgx.Identifier{table}.Sanitize()+
		` WHERE `+pgx.Identifier{keyColumn}.Sanitize()+` = $1`, key).Scan(&text)
	if errors.Is(err, pgx.ErrNoRows) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(columns, "|") + "\n" + text
}

// Tier is the organization's go-api tier and managed_by ("<null>" for NULL).
func (e *Env) Tier(ctx context.Context, t testing.TB, id uuid.UUID) (tier, managedBy string) {
	t.Helper()
	if err := e.Admin.QueryRow(ctx, `SELECT coalesce(tier, '<null>'), coalesce(managed_by, '<null>') FROM organizations WHERE id = $1`, id).
		Scan(&tier, &managedBy); err != nil {
		t.Fatal(err)
	}
	return tier, managedBy
}

// Intent is one organization_tier_intents row.
type Intent struct {
	Seq                  int64
	Tier, Source         string
	ManagedBy            *string
	Delivered, Dead      bool
	Attempts             int
	ErrorClass           *string
	NextAttemptInSeconds *float64
}

// Intents is the organization's intents in sequence order.
func Intents(ctx context.Context, t testing.TB, pool *pgxpool.Pool, id uuid.UUID) []Intent {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT intent_seq, tier, source, managed_by, delivered_at IS NOT NULL, dead_lettered_at IS NOT NULL, attempts,
		last_error_class, extract(epoch FROM next_attempt_at - now())::float8 FROM organization_tier_intents WHERE org_id = $1 ORDER BY intent_seq`, id)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Intent, error) {
		var i Intent
		err := r.Scan(&i.Seq, &i.Tier, &i.Source, &i.ManagedBy, &i.Delivered, &i.Dead, &i.Attempts, &i.ErrorClass, &i.NextAttemptInSeconds)
		return i, err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// AuditRows is the number of auth tier apply audit rows of the organization.
func (e *Env) AuditRows(ctx context.Context, t testing.TB, id uuid.UUID) int {
	t.Helper()
	var n int
	if err := e.Admin.QueryRow(ctx, `SELECT count(*) FROM auth.security_audit_events WHERE organization_id = $1 AND event_type = 'auth.organization.tier_applied'`, id.String()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Applier is auth-service's tier route over the store.
type Applier struct {
	Env *Env
	mu  sync.Mutex
	// Down answers every send unavailable; Refuse, when set, answers every send that 4xx status (404 with the
	// organization_not_found reason).
	Down   bool
	Refuse int
	sent   map[uuid.UUID][]int64
	stale  int
}

// TierApply is the route: ApplyTier with no actor, its errors classed as the route answers them.
func (a *Applier) TierApply(ctx context.Context, id uuid.UUID, in orgreactivate.TierIntent) (orgreactivate.TierApplied, error) {
	a.mu.Lock()
	down, refuse := a.Down, a.Refuse
	if a.sent == nil {
		a.sent = map[uuid.UUID][]int64{}
	}
	a.sent[id] = append(a.sent[id], in.IntentSeq)
	a.mu.Unlock()
	switch {
	case down:
		return orgreactivate.TierApplied{}, fmt.Errorf("%w: down", orgreactivate.ErrUnavailable)
	case refuse != 0:
		reason := ""
		if refuse == 404 {
			reason = "organization_not_found"
		}
		return orgreactivate.TierApplied{}, &orgreactivate.TierRefusedError{Status: refuse, Reason: reason}
	}
	_, applied, changed, err := a.Env.Store.ApplyTier(ctx, id, org.TierApply{Tier: in.Tier, ManagedBy: in.ManagedBy, Source: in.Source, IntentSeq: in.IntentSeq}, org.Actor{})
	switch {
	case errors.Is(err, org.ErrTierInvalid):
		return orgreactivate.TierApplied{}, &orgreactivate.TierRefusedError{Status: 400, Reason: "malformed"}
	case errors.Is(err, org.ErrNotFound):
		return orgreactivate.TierApplied{}, &orgreactivate.TierRefusedError{Status: 404, Reason: "organization_not_found"}
	case errors.Is(err, org.ErrRevisionConflict):
		return orgreactivate.TierApplied{}, &orgreactivate.TierRefusedError{Status: 409, Reason: "state_changed"}
	case err != nil:
		return orgreactivate.TierApplied{}, fmt.Errorf("%w: %w", orgreactivate.ErrUnavailable, err)
	}
	if !applied {
		a.mu.Lock()
		a.stale++
		a.mu.Unlock()
	}
	return orgreactivate.TierApplied{Applied: applied, Changed: changed}, nil
}

// Set changes Down and Refuse.
func (a *Applier) Set(down bool, refuse int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.Down, a.Refuse = down, refuse
}

// Sent is the sequences sent for the organization, in send order.
func (a *Applier) Sent(id uuid.UUID) []int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]int64(nil), a.sent[id]...)
}

// Stale is the number of sends auth answered applied false.
func (a *Applier) Stale() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stale
}

// Sorted reports whether seqs is ascending.
func Sorted(seqs []int64) bool {
	return sort.SliceIsSorted(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
}
