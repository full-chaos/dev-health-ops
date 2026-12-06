//go:build integration

package tierintent

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/tierauth"
)

func strp(v string) *string { return &v }

// record is one writer: a transaction that takes the intent lock, reads the state and records an intent.
func record(ctx context.Context, t *testing.T, env *tierauth.Env, id uuid.UUID, tier string, managedBy *string, source string) int64 {
	t.Helper()
	tx, err := env.Admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := Begin(ctx, tx, id); err != nil {
		t.Fatal(err)
	}
	seq, err := Record(ctx, tx, id, tier, managedBy, source, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return seq
}

func startEnv(t *testing.T) (context.Context, *tierauth.Env) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)
	return ctx, tierauth.Start(ctx, t)
}

func authSeq(ctx context.Context, t *testing.T, env *tierauth.Env, id uuid.UUID) *int64 {
	t.Helper()
	var seq *int64
	if err := env.Admin.QueryRow(ctx, `SELECT tier_intent_seq FROM auth.organizations WHERE id = $1`, id).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	return seq
}

// Eight writers at once on one organization record sequences 1..8, no gap and no repeat (the intent lock); another
// organization starts at 1.
func TestIntentSeqIsMonotonicPerOrgUnderConcurrentWriters(t *testing.T) {
	ctx, env := startEnv(t)
	a, b := tierOrg(ctx, t, env, "community", strp("stripe")), tierOrg(ctx, t, env, "community", strp("stripe"))
	var wg sync.WaitGroup
	seqs := make([]int64, 8)
	errs := make([]error, 8)
	for i := range seqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := env.Admin.Begin(ctx)
			if err != nil {
				errs[i] = err
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err = Begin(ctx, tx, a); err == nil {
				if seqs[i], err = Record(ctx, tx, a, "team", strp("manual"), SourceAdmin, time.Now()); err == nil {
					err = tx.Commit(ctx)
				}
			}
			errs[i] = err
		}()
	}
	wg.Wait()
	seen := map[int64]bool{}
	for i, err := range errs {
		if err != nil {
			t.Fatalf("writer %d: %v", i, err)
		}
		seen[seqs[i]] = true
	}
	for want := int64(1); want <= 8; want++ {
		if !seen[want] {
			t.Fatalf("sequences %v: %d missing", seqs, want)
		}
	}
	if seq := record(ctx, t, env, b, "team", nil, SourceStripe); seq != 1 {
		t.Fatalf("another organization's first sequence = %d, want 1", seq)
	}
}

// A store failure aside, the delivery sends the intent and marks it delivered once auth-service applies it.
func TestDeliverMarksTheIntentAndAuthAppliesIt(t *testing.T) {
	ctx, env := startEnv(t)
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	applier := &tierauth.Applier{Env: env}
	d := NewDeliverer(env.Admin, applier, nil)
	seq := record(ctx, t, env, id, "team", nil, SourceStripe)
	outcome, err := d.Deliver(ctx, id, seq)
	if err != nil || outcome != Applied {
		t.Fatalf("Deliver = %v, %v; want applied", outcome, err)
	}
	intents := tierauth.Intents(ctx, t, env.Admin, id)
	if len(intents) != 1 || !intents[0].Delivered || intents[0].Attempts != 1 {
		t.Fatalf("intents %+v, want one delivered after one attempt", intents)
	}
	if tier, _ := env.Tier(ctx, t, id); tier != "team" {
		t.Fatalf("organizations.tier = %s, want team (written by auth-service)", tier)
	}
	if got := authSeq(ctx, t, env, id); got == nil || *got != seq {
		t.Fatalf("auth tier_intent_seq = %v, want %d", got, seq)
	}
}

// With auth-service down the intent stays undelivered after one attempt, with a backoff; a loop pass after the backoff
// delivers it, and the backlog gauges count it while it waits.
func TestLoopDeliversWhatTheFastPathMissed(t *testing.T) {
	ctx, env := startEnv(t)
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	applier := &tierauth.Applier{Env: env, Down: true}
	var logs bytes.Buffer
	d := NewDeliverer(env.Admin, applier, slog.New(slog.NewTextHandler(&logs, nil)))
	seq := record(ctx, t, env, id, "enterprise", nil, SourceStripe)
	if outcome, err := d.Deliver(ctx, id, seq); err != nil || outcome != Pending {
		t.Fatalf("auth down: %v, %v; want pending", outcome, err)
	}
	intents := tierauth.Intents(ctx, t, env.Admin, id)
	if len(intents) != 1 || intents[0].Delivered || intents[0].Attempts != 1 || intents[0].ErrorClass == nil ||
		*intents[0].ErrorClass != "unavailable" || intents[0].NextAttemptInSeconds == nil || *intents[0].NextAttemptInSeconds < 20 {
		t.Fatalf("intents %+v, want one undelivered, one attempt, class unavailable, a backoff of about 30 s", intents)
	}
	if !strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("no WARN for the failed send: %s", logs.String())
	}
	d.Pass(ctx)
	if pendingGauge.Load() < 1 || len(applier.Sent(id)) != 1 {
		t.Fatalf("pass inside the backoff: pending gauge %d, sends %v; want counted and not sent", pendingGauge.Load(), applier.Sent(id))
	}
	applier.Set(false, 0)
	d.now = func() time.Time { return time.Now().Add(31 * time.Second) }
	d.Pass(ctx)
	if intents := tierauth.Intents(ctx, t, env.Admin, id); !intents[0].Delivered {
		t.Fatalf("the loop pass after the backoff did not deliver: %+v", intents)
	}
	if tier, _ := env.Tier(ctx, t, id); tier != "enterprise" {
		t.Fatalf("organizations.tier = %s, want enterprise", tier)
	}
}

// An organization's intents go out oldest first, none superseded: a failure on the first holds the second; once the
// first applies (an admin intent's managed_by included), the second follows under auth's rule.
func TestDeliveryIsOldestFirstAndStopsAtTheFirstFailure(t *testing.T) {
	ctx, env := startEnv(t)
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	applier := &tierauth.Applier{Env: env, Down: true}
	d := NewDeliverer(env.Admin, applier, nil)
	record(ctx, t, env, id, "team", strp("manual"), SourceAdmin)
	record(ctx, t, env, id, "enterprise", nil, SourceStripe)
	if err := d.DeliverOrg(ctx, id); err != nil {
		t.Fatal(err)
	}
	if sent := applier.Sent(id); len(sent) != 1 || sent[0] != 1 {
		t.Fatalf("sends with auth down %v, want only seq 1", sent)
	}
	applier.Set(false, 0)
	d.now = func() time.Time { return time.Now().Add(31 * time.Second) }
	if err := d.DeliverOrg(ctx, id); err != nil {
		t.Fatal(err)
	}
	if sent := applier.Sent(id); len(sent) != 3 || sent[1] != 1 || sent[2] != 2 {
		t.Fatalf("sends %v, want 1 again, then 2", sent)
	}
	if tier, managed := env.Tier(ctx, t, id); tier != "team" || managed != "manual" {
		t.Fatalf("organizations = %s/%s, want team/manual (the admin intent, then a Stripe intent that keeps a manual tier)", tier, managed)
	}
}

// Two loops and a writer's delivery at once on one organization apply each intent once: one auth audit row per intent,
// no stale send.
func TestTwoDeliverersApplyEachIntentOnce(t *testing.T) {
	ctx, env := startEnv(t)
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	applier := &tierauth.Applier{Env: env}
	for _, tier := range []string{"team", "enterprise", "community", "team", "enterprise"} {
		record(ctx, t, env, id, tier, nil, SourceStripe)
	}
	deliverers := []*Deliverer{NewDeliverer(env.Admin, applier, nil), NewDeliverer(env.Admin, applier, nil), NewDeliverer(env.Admin, applier, nil)}
	var wg sync.WaitGroup
	for _, d := range deliverers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5 {
				if err := d.DeliverOrg(ctx, id); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	sent := applier.Sent(id)
	if len(sent) != 5 || !tierauth.Sorted(sent) || applier.Stale() != 0 {
		t.Fatalf("sends %v (stale %d), want 1..5 once each in order", sent, applier.Stale())
	}
	if n := env.AuditRows(ctx, t, id); n != 5 {
		t.Fatalf("auth tier_applied audit rows = %d, want 5", n)
	}
}

// An intent auth-service answers stale (applied false: a newer one is already applied) is delivered: no retry and no
// second audit row.
func TestStaleIntentAnswerCountsAsDelivered(t *testing.T) {
	ctx, env := startEnv(t)
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	if _, applied, _, err := env.Store.ApplyTier(ctx, id, org.TierApply{Tier: "team", Source: SourceStripe, IntentSeq: 5}, org.Actor{}); err != nil || !applied {
		t.Fatalf("seed apply: %v %v", applied, err)
	}
	applier := &tierauth.Applier{Env: env}
	d := NewDeliverer(env.Admin, applier, nil)
	seq := record(ctx, t, env, id, "enterprise", nil, SourceStripe)
	if outcome, err := d.Deliver(ctx, id, seq); err != nil || outcome != Applied {
		t.Fatalf("Deliver = %v, %v; want delivered", outcome, err)
	}
	d.now = func() time.Time { return time.Now().Add(time.Hour) }
	d.Pass(ctx)
	if sent := applier.Sent(id); len(sent) != 1 || applier.Stale() != 1 {
		t.Fatalf("sends %v (stale %d), want one stale send and no retry", sent, applier.Stale())
	}
	if n := env.AuditRows(ctx, t, id); n != 1 {
		t.Fatalf("audit rows = %d, want only the seed apply's", n)
	}
	if tier, _ := env.Tier(ctx, t, id); tier != "team" {
		t.Fatalf("organizations.tier = %s, want team (the stale intent wrote nothing)", tier)
	}
}

// A refusal of the intent itself (404 organization_not_found, 400) dead-letters it after one send, with one WARN, and
// holds the organization's later intents; an outage retries after the backoff and not before.
func TestPermanentFailureDeadLettersAndTransientBacksOff(t *testing.T) {
	ctx, env := startEnv(t)
	for _, status := range []int{404, 400} {
		id := tierOrg(ctx, t, env, "community", strp("stripe"))
		applier := &tierauth.Applier{Env: env, Refuse: status}
		var logs bytes.Buffer
		d := NewDeliverer(env.Admin, applier, slog.New(slog.NewTextHandler(&logs, nil)))
		first := record(ctx, t, env, id, "team", nil, SourceStripe)
		second := record(ctx, t, env, id, "enterprise", nil, SourceStripe)
		if outcome, err := d.Deliver(ctx, id, first); err != nil || outcome != DeadLettered {
			t.Fatalf("%d: %v, %v; want dead-lettered", status, outcome, err)
		}
		if outcome, err := d.Deliver(ctx, id, second); err != nil || outcome != DeadLettered {
			t.Fatalf("%d: the later intent %v, %v; want held behind the dead letter", status, outcome, err)
		}
		d.now = func() time.Time { return time.Now().Add(time.Hour) }
		d.Pass(ctx)
		intents := tierauth.Intents(ctx, t, env.Admin, id)
		if len(applier.Sent(id)) != 1 || !intents[0].Dead || intents[0].Attempts != 1 || intents[1].Dead || intents[1].Delivered || intents[1].Attempts != 0 {
			t.Fatalf("%d: sends %v, intents %+v; want one send, the first dead-lettered, the second untouched", status, applier.Sent(id), intents)
		}
		if n := strings.Count(logs.String(), "dead-lettered"); n != 1 {
			t.Fatalf("%d: %d dead-letter WARN lines, want 1:\n%s", status, n, logs.String())
		}
		if deadLetteredGauge.Load() < 1 {
			t.Fatalf("%d: dead-letter gauge %d after a pass", status, deadLetteredGauge.Load())
		}
	}
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	applier := &tierauth.Applier{Env: env, Down: true}
	d := NewDeliverer(env.Admin, applier, nil)
	record(ctx, t, env, id, "team", nil, SourceStripe)
	_ = d.DeliverOrg(ctx, id)
	applier.Set(false, 0)
	_ = d.DeliverOrg(ctx, id)
	if sent := applier.Sent(id); len(sent) != 1 {
		t.Fatalf("sends %v inside the backoff, want 1", sent)
	}
	d.now = func() time.Time { return time.Now().Add(31 * time.Second) }
	_ = d.DeliverOrg(ctx, id)
	if intents := tierauth.Intents(ctx, t, env.Admin, id); len(applier.Sent(id)) != 2 || !intents[0].Delivered || intents[0].Attempts != 2 {
		t.Fatalf("after the backoff: sends %v, intents %+v; want the retry delivered", applier.Sent(id), intents)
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

// State.NewestPending is the highest sequence of the intents the effective state folds (undelivered and not
// dead-lettered), read in the same statement as the fold; 0 with none.
func TestBeginReadsTheNewestPendingSeqWithTheFold(t *testing.T) {
	ctx, env := startEnv(t)
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	newest := func() int64 {
		t.Helper()
		tx, err := env.Admin.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		state, err := Begin(ctx, tx, id)
		if err != nil || !state.Found {
			t.Fatalf("Begin: %+v, %v", state, err)
		}
		return state.NewestPending
	}
	if got := newest(); got != 0 {
		t.Fatalf("no intent: %d, want 0", got)
	}
	record(ctx, t, env, id, "team", nil, SourceStripe)
	record(ctx, t, env, id, "enterprise", nil, SourceStripe)
	if _, err := env.Admin.Exec(ctx, `UPDATE organization_tier_intents SET dead_lettered_at = now() WHERE org_id = $1 AND intent_seq = 1`, id); err != nil {
		t.Fatal(err)
	}
	if got := newest(); got != 2 {
		t.Fatalf("dead seq 1, pending seq 2: %d, want 2", got)
	}
	if _, err := env.Admin.Exec(ctx, `UPDATE organization_tier_intents SET delivered_at = now() WHERE org_id = $1 AND intent_seq = 2`, id); err != nil {
		t.Fatal(err)
	}
	if got := newest(); got != 0 {
		t.Fatalf("seq 2 delivered, seq 1 dead: %d, want 0", got)
	}
}

// seedSQL runs one statement of a test seed.
func seedSQL(ctx context.Context, t *testing.T, env *tierauth.Env, sql string, args ...any) {
	t.Helper()
	if _, err := env.Admin.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

// blockedHeads gives the test its organizations by the state of their oldest undelivered intent: dead (dead-lettered,
// a due intent behind it), backoff (waiting out a backoff, a due intent behind it), due (recorded first), retried (a
// backoff that has passed, recorded after due) and done (every intent delivered).
func blockedHeads(ctx context.Context, t *testing.T, env *tierauth.Env) (dead, backoff, due, retried, done uuid.UUID) {
	t.Helper()
	dead, backoff = tierOrg(ctx, t, env, "community", strp("stripe")), tierOrg(ctx, t, env, "community", strp("stripe"))
	due, retried = tierOrg(ctx, t, env, "community", strp("stripe")), tierOrg(ctx, t, env, "community", strp("stripe"))
	done = tierOrg(ctx, t, env, "community", strp("stripe"))
	for _, id := range []uuid.UUID{dead, backoff} {
		record(ctx, t, env, id, "team", nil, SourceStripe)
		record(ctx, t, env, id, "enterprise", nil, SourceStripe)
	}
	seedSQL(ctx, t, env, `UPDATE organization_tier_intents SET dead_lettered_at = now(), attempts = 1 WHERE org_id = $1 AND intent_seq = 1`, dead)
	seedSQL(ctx, t, env, `UPDATE organization_tier_intents SET next_attempt_at = now() + interval '1 hour', attempts = 1 WHERE org_id = $1 AND intent_seq = 1`, backoff)
	record(ctx, t, env, due, "team", nil, SourceStripe)
	record(ctx, t, env, retried, "team", nil, SourceStripe)
	seedSQL(ctx, t, env, `UPDATE organization_tier_intents SET next_attempt_at = now() - interval '1 minute', attempts = 1 WHERE org_id = $1`, retried)
	record(ctx, t, env, done, "team", nil, SourceStripe)
	seedSQL(ctx, t, env, `UPDATE organization_tier_intents SET delivered_at = now(), attempts = 1 WHERE org_id = $1`, done)
	return dead, backoff, due, retried, done
}

// The loop's batch holds only organizations whose oldest undelivered intent can be sent now, oldest head first: an
// organization whose head is dead-lettered or waiting out a backoff takes no place, even with a due intent behind it.
func TestDueOrgsSkipsAnOrganizationWhoseOldestIntentIsBlocked(t *testing.T) {
	ctx, env := startEnv(t)
	dead, backoff, due, retried, _ := blockedHeads(ctx, t, env)
	d := NewDeliverer(env.Admin, &tierauth.Applier{Env: env}, nil)
	got, err := d.dueOrgs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != due || got[1] != retried {
		t.Fatalf("batch %v, want [due %v, retried %v] (dead-lettered head %v and backoff head %v take no place)", got, due, retried, dead, backoff)
	}
}

// Every organization in the batch has, under the head read step sends from (oldestSQL), a head that is not
// dead-lettered and is due, and that head is its oldest undelivered intent.
func TestDueOrgsReturnsOnlyOrganizationsWhoseOldestIntentIsSendable(t *testing.T) {
	ctx, env := startEnv(t)
	dead, backoff, due, retried, done := blockedHeads(ctx, t, env)
	d := NewDeliverer(env.Admin, &tierauth.Applier{Env: env}, nil)
	got, err := d.dueOrgs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[uuid.UUID]bool{}
	for _, org := range got {
		seen[org] = true
		tx, err := env.Admin.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var id, seq, oldest int64
		var tier, source string
		var managedBy *string
		var attempts int
		var isDead bool
		var next *time.Time
		err = tx.QueryRow(ctx, oldestSQL, org).Scan(&id, &seq, &tier, &managedBy, &source, &attempts, &isDead, &next)
		if err == nil {
			err = tx.QueryRow(ctx, `SELECT min(intent_seq) FROM organization_tier_intents WHERE org_id = $1 AND delivered_at IS NULL`, org).Scan(&oldest)
		}
		_ = tx.Rollback(ctx)
		if err != nil {
			t.Fatalf("%v: head read: %v", org, err)
		}
		if isDead || (next != nil && next.After(d.now().UTC())) || seq != oldest {
			t.Errorf("%v in the batch: head seq %d (oldest undelivered %d) dead %v next %v; want a head step can send now", org, seq, oldest, isDead, next)
		}
	}
	for name, org := range map[string]uuid.UUID{"dead-lettered head": dead, "backoff head": backoff, "all delivered": done} {
		if seen[org] {
			t.Errorf("%s %v is in the batch %v", name, org, got)
		}
	}
	if !seen[due] || !seen[retried] || len(got) != 2 {
		t.Fatalf("batch %v, want exactly the due %v and retried %v organizations", got, due, retried)
	}
}

// A full batch of blocked organizations (each a dead-lettered head with a due intent behind it) does not starve a
// due organization: one pass delivers it and sends nothing for the blocked ones.
func TestBlockedOrganizationsDoNotStarveADueOrganization(t *testing.T) {
	ctx, env := startEnv(t)
	seedSQL(ctx, t, env, `WITH o AS (INSERT INTO public.organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
		SELECT gen_random_uuid(), 'blocked-org-' || g, 'blocked-org-' || g, 'community', 'stripe', true, now(), now() FROM generate_series(1, $1::int) g RETURNING id)
		INSERT INTO organization_tier_intents (org_id, intent_seq, tier, source, created_at, attempts, dead_lettered_at)
		SELECT o.id, s, 'team', 'stripe', now(), CASE WHEN s = 1 THEN 1 ELSE 0 END, CASE WHEN s = 1 THEN now() END FROM o CROSS JOIN generate_series(1, 2) s`, loopOrgs)
	id := tierOrg(ctx, t, env, "community", strp("stripe"))
	applier := &tierauth.Applier{Env: env, Down: true}
	d := NewDeliverer(env.Admin, applier, nil)
	record(ctx, t, env, id, "team", nil, SourceStripe)
	if err := d.DeliverOrg(ctx, id); err != nil {
		t.Fatal(err)
	}
	applier.Set(false, 0)
	d.now = func() time.Time { return time.Now().Add(31 * time.Second) }
	d.Pass(ctx)
	if intents := tierauth.Intents(ctx, t, env.Admin, id); len(intents) != 1 || !intents[0].Delivered {
		t.Fatalf("intents %+v, want the due organization's intent delivered by one pass behind %d blocked organizations", intents, loopOrgs)
	}
	if tier, _ := env.Tier(ctx, t, id); tier != "team" {
		t.Fatalf("organizations.tier = %s, want team", tier)
	}
	var touched int
	if err := env.Admin.QueryRow(ctx, `SELECT count(*) FROM organization_tier_intents WHERE org_id <> $1 AND (delivered_at IS NOT NULL OR attempts > CASE WHEN intent_seq = 1 THEN 1 ELSE 0 END)`, id).Scan(&touched); err != nil || touched != 0 {
		t.Fatalf("blocked intents sent or marked: %d (%v), want 0", touched, err)
	}
}
