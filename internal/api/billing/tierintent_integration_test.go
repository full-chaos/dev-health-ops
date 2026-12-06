//go:build integration

package billing

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/tierauth"
)

// tierWorld is one database with both schemas, a team plan, auth-service's tier route over its store, and the billing
// handlers with the switch off (off) and on (on, delivering through the route).
type tierWorld struct {
	ctx     context.Context
	env     *tierauth.Env
	applier *tierauth.Applier
	off, on handlers
	plan    uuid.UUID
	now     time.Time
}

func newTierWorld(t *testing.T) *tierWorld {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)
	env := tierauth.Start(ctx, t)
	w := &tierWorld{ctx: ctx, env: env, applier: &tierauth.Applier{Env: env}, plan: uuid.New(), now: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)}
	if _, err := env.Admin.Exec(ctx, `INSERT INTO billing_plans (id, key, name, tier, is_active, display_order) VALUES ($1, 'tier-intent-team', 'Team', 'team', true, 0)`, w.plan); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clock := func() time.Time { return w.now }
	w.off = handlers{pool: env.Admin, db: querierOf(env.Admin), logger: logger, now: clock}
	w.on = w.off
	w.on.tierIntents = tierintent.NewDeliverer(env.Admin, w.applier, logger)
	return w
}

// w1 is the subscription sync (W1) of an active subscription on the team plan, through the subscription event's
// transaction and delivery.
func (w *tierWorld) w1(t *testing.T, h handlers, id uuid.UUID) {
	t.Helper()
	row := upsertedSubscription{id: uuid.New(), pricePlan: w.plan, status: "active", periodEnd: w.now.Add(30 * 24 * time.Hour), customer: "cus_tier"}
	if err := h.inTxDelivering(w.ctx, func(ctx context.Context, tx pgx.Tx) error { return h.syncOrgLicense(ctx, tx, id, row, w.now) }); err != nil {
		t.Fatalf("W1: %v", err)
	}
}

// w2 is subscription.deleted's revoke (W2).
func (w *tierWorld) w2(t *testing.T, h handlers, id uuid.UUID) {
	t.Helper()
	h.revokeLicense(w.ctx, id.String())
}

// w3 is checkout.session.completed's license persist (W3) of tier.
func (w *tierWorld) w3(t *testing.T, h handlers, id uuid.UUID, tier string) bool {
	t.Helper()
	return h.persistLicense(w.ctx, id.String(), tier, "license-text-"+tier, "cus_tier")
}

func (w *tierWorld) orgRow(t *testing.T, id uuid.UUID) string {
	return w.env.Row(w.ctx, t, "organizations", "id", id)
}

func (w *tierWorld) licenseRow(t *testing.T, id uuid.UUID) string {
	return w.env.Row(w.ctx, t, "org_licenses", "org_id", id)
}

func (w *tierWorld) intentCount(t *testing.T) int {
	t.Helper()
	var n int
	if err := w.env.Admin.QueryRow(w.ctx, `SELECT count(*) FROM organization_tier_intents`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func storedLicense(t *testing.T, w *tierWorld, id uuid.UUID) (tier string, valid bool) {
	t.Helper()
	if err := w.env.Admin.QueryRow(w.ctx, `SELECT tier, is_valid FROM org_licenses WHERE org_id = $1`, id).Scan(&tier, &valid); err != nil {
		t.Fatal(err)
	}
	return tier, valid
}

// With the switch off W1, W2 and W3 write organizations.tier themselves, as today, and nothing reads or writes the
// intent table.
func TestTierWritersWithTheSwitchOffRecordNoIntent(t *testing.T) {
	w := newTierWorld(t)
	a, b, c := tierOrg(w.ctx, t, w.env, "community", strp("stripe")), tierOrg(w.ctx, t, w.env, "team", strp("stripe")), tierOrg(w.ctx, t, w.env, "community", strp("stripe"))
	w.w1(t, w.off, a)
	w.w2(t, w.off, b)
	w.w3(t, w.off, c, "enterprise")
	for id, want := range map[uuid.UUID]string{a: "team", b: "community", c: "enterprise"} {
		if tier, _ := w.env.Tier(w.ctx, t, id); tier != want {
			t.Errorf("%s: tier %s, want %s written by go-api", id, tier, want)
		}
	}
	if n := w.intentCount(t); n != 0 {
		t.Fatalf("%d intents with the switch off, want 0", n)
	}
}

// With the switch on (auth-service down, so nothing is applied yet) W1 records one Stripe intent, upserts the license
// and leaves the organizations row exactly as it was.
func TestStripeSubscriptionWithTheSwitchOnRecordsAnIntentNotATierWrite(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "community", strp("stripe"))
	before := w.orgRow(t, id)
	w.w1(t, w.on, id)
	intents := tierauth.Intents(w.ctx, t, w.env.Admin, id)
	if len(intents) != 1 || intents[0].Seq != 1 || intents[0].Tier != "team" || intents[0].Source != "stripe" || intents[0].ManagedBy != nil {
		t.Fatalf("intents %+v, want one Stripe intent team seq 1", intents)
	}
	if tier, valid := storedLicense(t, w, id); tier != "team" || !valid {
		t.Fatalf("license %s valid %v, want team valid", tier, valid)
	}
	if after := w.orgRow(t, id); after != before {
		t.Fatalf("go-api wrote the organizations row:\n%s\n%s", before, after)
	}
}

// W2 with the switch on records one community intent, invalidates the license, and leaves the organizations row.
func TestSubscriptionDeletedWithTheSwitchOnRecordsACommunityIntent(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	w.env.License(w.ctx, t, id, "team", "stripe")
	before := w.orgRow(t, id)
	w.w2(t, w.on, id)
	intents := tierauth.Intents(w.ctx, t, w.env.Admin, id)
	if len(intents) != 1 || intents[0].Tier != "community" || intents[0].Source != "stripe" {
		t.Fatalf("intents %+v, want one community Stripe intent", intents)
	}
	if tier, valid := storedLicense(t, w, id); tier != "community" || valid {
		t.Fatalf("license %s valid %v, want community invalid", tier, valid)
	}
	if after := w.orgRow(t, id); after != before {
		t.Fatalf("go-api wrote the organizations row:\n%s\n%s", before, after)
	}
}

// W3 with the switch on records one Stripe intent, writes the license and leaves the organizations row.
func TestCheckoutCompletedWithTheSwitchOnRecordsAnIntent(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "community", strp("stripe"))
	before := w.orgRow(t, id)
	if !w.w3(t, w.on, id, "enterprise") {
		t.Fatal("persistLicense reported nothing persisted")
	}
	intents := tierauth.Intents(w.ctx, t, w.env.Admin, id)
	if len(intents) != 1 || intents[0].Tier != "enterprise" || intents[0].Source != "stripe" || intents[0].Seq != 1 {
		t.Fatalf("intents %+v, want one Stripe intent enterprise seq 1", intents)
	}
	if tier, valid := storedLicense(t, w, id); tier != "enterprise" || !valid {
		t.Fatalf("license %s valid %v", tier, valid)
	}
	if after := w.orgRow(t, id); after != before {
		t.Fatalf("go-api wrote the organizations row:\n%s\n%s", before, after)
	}
}

// After the writer's commit its delivery sends the intent: delivered, auth's sequence recorded, the tier written by
// auth-service (W1, W2, W3).
func TestFastPathDeliversAndMarksTheIntent(t *testing.T) {
	w := newTierWorld(t)
	a, b, c := tierOrg(w.ctx, t, w.env, "community", strp("stripe")), tierOrg(w.ctx, t, w.env, "team", strp("stripe")), tierOrg(w.ctx, t, w.env, "community", strp("stripe"))
	w.w1(t, w.on, a)
	w.w2(t, w.on, b)
	w.w3(t, w.on, c, "enterprise")
	for id, want := range map[uuid.UUID]string{a: "team", b: "community", c: "enterprise"} {
		intents := tierauth.Intents(w.ctx, t, w.env.Admin, id)
		if len(intents) != 1 || !intents[0].Delivered || len(w.applier.Sent(id)) != 1 {
			t.Errorf("%s: intents %+v sends %v, want one delivered by the writer", id, intents, w.applier.Sent(id))
		}
		if tier, _ := w.env.Tier(w.ctx, t, id); tier != want {
			t.Errorf("%s: tier %s, want %s", id, tier, want)
		}
		var seq *int64
		if err := w.env.Admin.QueryRow(w.ctx, `SELECT tier_intent_seq FROM auth.organizations WHERE id = $1`, id).Scan(&seq); err != nil || seq == nil || *seq != 1 {
			t.Errorf("%s: auth tier_intent_seq %v (%v), want 1", id, seq, err)
		}
	}
}

// The intent and the license commit together: a license write that fails after the intent leaves neither.
func TestIntentAndLicenseCommitTogether(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "community", strp("stripe"))
	if _, err := w.env.Admin.Exec(w.ctx, fmt.Sprintf(`CREATE FUNCTION planted_license_failure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF NEW.org_id = '%s' THEN RAISE EXCEPTION 'planted license failure'; END IF; RETURN NEW; END $$;
CREATE TRIGGER planted_license_failure BEFORE INSERT OR UPDATE ON org_licenses FOR EACH ROW EXECUTE FUNCTION planted_license_failure();`, id)); err != nil {
		t.Fatal(err)
	}
	if w.w3(t, w.on, id, "enterprise") {
		t.Fatal("persistLicense reported success over a failed license write")
	}
	if n := len(tierauth.Intents(w.ctx, t, w.env.Admin, id)); n != 0 {
		t.Fatalf("%d intents after the rolled back write, want 0", n)
	}
	if row := w.licenseRow(t, id); row != "" {
		t.Fatalf("a license row after the rolled back write: %s", row)
	}
}

// An organization or a license managed manually (as the pending intents leave it) records no intent, makes no auth call
// and leaves the license as it is, in W1, W2 and W3: legacy skips the whole sync.
func TestManualOrgOrLicenseRecordsNoIntentAndNoLicenseWrite(t *testing.T) {
	w := newTierWorld(t)
	for _, c := range []struct {
		name                 string
		orgManaged, licensed string
	}{{"manual org", "manual", "stripe"}, {"manual license", "stripe", "manual"}} {
		for writer, run := range map[string]func(uuid.UUID){
			"W1": func(id uuid.UUID) { w.w1(t, w.on, id) },
			"W2": func(id uuid.UUID) { w.w2(t, w.on, id) },
			"W3": func(id uuid.UUID) { w.w3(t, w.on, id, "enterprise") },
		} {
			id := tierOrg(w.ctx, t, w.env, "team", strp(c.orgManaged))
			w.env.License(w.ctx, t, id, "team", c.licensed)
			org, license := w.orgRow(t, id), w.licenseRow(t, id)
			run(id)
			if n := len(tierauth.Intents(w.ctx, t, w.env.Admin, id)); n != 0 || len(w.applier.Sent(id)) != 0 {
				t.Errorf("%s %s: %d intents, sends %v; want none", c.name, writer, n, w.applier.Sent(id))
			}
			if w.orgRow(t, id) != org || w.licenseRow(t, id) != license {
				t.Errorf("%s %s: the organization or the license changed", c.name, writer)
			}
		}
	}
}

// recordAdmin records an admin intent as the admin PATCH does (the intent lock, the state, the intent).
func (w *tierWorld) recordAdmin(t *testing.T, id uuid.UUID, tier, managedBy string) {
	t.Helper()
	tx, err := w.env.Admin.Begin(w.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(w.ctx) }()
	if _, err := tierintent.Begin(w.ctx, tx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := tierintent.Record(w.ctx, tx, id, tier, &managedBy, tierintent.SourceAdmin, w.now); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(w.ctx); err != nil {
		t.Fatal(err)
	}
}

// deliverLater brings auth-service back and runs a delivery an hour on (past any backoff).
func (w *tierWorld) deliverLater(t *testing.T, id uuid.UUID) {
	t.Helper()
	w.applier.Set(false, 0)
	later := tierintent.NewDeliverer(w.env.Admin, w.applier, nil).WithClock(func() time.Time { return time.Now().Add(time.Hour) })
	if err := later.DeliverOrg(w.ctx, id); err != nil {
		t.Fatal(err)
	}
}

// A pending admin intent that makes the organization manual (auth-service down) is what the Stripe guard reads: the
// event records no intent and writes no license tier; once auth is back, organizations and the license are what the
// legacy one-transaction run leaves (managed manual, the tier and the license untouched by Stripe).
func TestGuardsReadThePendingIntentNotTheLaggingRow(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	w.env.License(w.ctx, t, id, "team", "stripe")
	w.recordAdmin(t, id, "team", "manual")
	license := w.licenseRow(t, id)
	w.w3(t, w.on, id, "enterprise")
	if intents := tierauth.Intents(w.ctx, t, w.env.Admin, id); len(intents) != 1 || intents[0].Source != "admin" {
		t.Fatalf("intents %+v, want only the admin intent", intents)
	}
	if w.licenseRow(t, id) != license {
		t.Fatal("the Stripe event wrote the license of an organization the pending intent makes manual")
	}
	w.deliverLater(t, id)
	if tier, managed := w.env.Tier(w.ctx, t, id); tier != "team" || managed != "manual" {
		t.Fatalf("organizations = %s/%s, want team/manual (the legacy run)", tier, managed)
	}
}

// The change test reads the pending tier: a pending admin intent to community (auth down), then a Stripe event for the
// row's old tier, team: an intent is recorded, and the final tier is the legacy one (team).
func TestChangeDetectReadsThePendingTier(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	w.recordAdmin(t, id, "community", "stripe")
	w.w3(t, w.on, id, "team")
	if intents := tierauth.Intents(w.ctx, t, w.env.Admin, id); len(intents) != 2 || intents[1].Source != "stripe" || intents[1].Tier != "team" {
		t.Fatalf("intents %+v, want the admin intent and a Stripe team intent", intents)
	}
	w.deliverLater(t, id)
	if tier, managed := w.env.Tier(w.ctx, t, id); tier != "team" || managed != "stripe" {
		t.Fatalf("organizations = %s/%s, want team/stripe (the legacy run)", tier, managed)
	}
}

// rowWithout drops the named columns of a tierauth row text (and keeps the column list check).
func rowWithout(t *testing.T, row string, drop ...string) string {
	t.Helper()
	header, values, ok := strings.Cut(row, "\n")
	if !ok {
		return row
	}
	columns, parts := strings.Split(header, "|"), strings.Split(values, "|")
	if len(columns) != len(parts) {
		t.Fatalf("row %q: %d columns, %d values", row, len(columns), len(parts))
	}
	var kept []string
	for i, c := range columns {
		dropped := false
		for _, d := range drop {
			dropped = dropped || c == d
		}
		if !dropped {
			kept = append(kept, c+"="+parts[i])
		}
	}
	return strings.Join(kept, "|")
}

func column(t *testing.T, row, name string) string {
	t.Helper()
	header, values, _ := strings.Cut(row, "\n")
	columns, parts := strings.Split(header, "|"), strings.Split(values, "|")
	for i, c := range columns {
		if c == name && i < len(parts) {
			return parts[i]
		}
	}
	t.Fatalf("no column %s in %q", name, row)
	return ""
}

// Differential: per class, the same Stripe write with the switch off and on (then delivered) leaves the same
// organizations row (every column but the keys and the name; updated_at moved on both or on neither) and the same
// org_licenses row (every column but the keys).
func TestDifferentialTierWritesSwitchOffVersusOn(t *testing.T) {
	w := newTierWorld(t)
	type seed struct {
		tier, managed string
		license       *[2]string
	}
	lic := func(tier, managed string) *[2]string { return &[2]string{tier, managed} }
	for _, c := range []struct {
		name  string
		seed  seed
		write func(h handlers, id uuid.UUID)
	}{
		{"stripe new tier", seed{"community", "stripe", nil}, func(h handlers, id uuid.UUID) { w.w3(t, h, id, "enterprise") }},
		{"stripe same tier", seed{"enterprise", "stripe", lic("enterprise", "stripe")}, func(h handlers, id uuid.UUID) { w.w3(t, h, id, "enterprise") }},
		{"manual org", seed{"team", "manual", lic("team", "stripe")}, func(h handlers, id uuid.UUID) { w.w3(t, h, id, "enterprise") }},
		{"manual license", seed{"team", "stripe", lic("team", "manual")}, func(h handlers, id uuid.UUID) { w.w1(t, h, id) }},
		{"deleted", seed{"team", "stripe", lic("team", "stripe")}, func(h handlers, id uuid.UUID) { w.w2(t, h, id) }},
		{"deleted community", seed{"community", "stripe", lic("community", "stripe")}, func(h handlers, id uuid.UUID) { w.w2(t, h, id) }},
		{"subscription, no license row", seed{"community", "stripe", nil}, func(h handlers, id uuid.UUID) { w.w1(t, h, id) }},
	} {
		ids := map[string]uuid.UUID{}
		before := map[string]string{}
		for _, side := range []string{"off", "on"} {
			id := tierOrg(w.ctx, t, w.env, c.seed.tier, strp(c.seed.managed))
			if c.seed.license != nil {
				w.env.License(w.ctx, t, id, c.seed.license[0], c.seed.license[1])
			}
			ids[side], before[side] = id, w.orgRow(t, id)
			before[side+"-license"] = w.licenseRow(t, id)
		}
		c.write(w.off, ids["off"])
		c.write(w.on, ids["on"])
		after := map[string]string{"off": w.orgRow(t, ids["off"]), "on": w.orgRow(t, ids["on"])}
		keys := []string{"id", "slug", "name", "created_at", "updated_at"}
		if off, on := rowWithout(t, after["off"], keys...), rowWithout(t, after["on"], keys...); off != on {
			t.Errorf("%s: organizations differ:\noff %s\non  %s", c.name, off, on)
		}
		movedOff := column(t, after["off"], "updated_at") != column(t, before["off"], "updated_at")
		movedOn := column(t, after["on"], "updated_at") != column(t, before["on"], "updated_at")
		if movedOff != movedOn {
			t.Errorf("%s: updated_at moved off %v, on %v", c.name, movedOff, movedOn)
		}
		licenseKeys := []string{"id", "org_id", "created_at", "updated_at"}
		offLicense, onLicense := w.licenseRow(t, ids["off"]), w.licenseRow(t, ids["on"])
		if (offLicense == "") != (onLicense == "") || (offLicense != "" && rowWithout(t, offLicense, licenseKeys...) != rowWithout(t, onLicense, licenseKeys...)) {
			t.Errorf("%s: org_licenses differ:\noff %s\non  %s", c.name, offLicense, onLicense)
		}
		if offLicense != "" && onLicense != "" && before["off-license"] != "" && before["on-license"] != "" {
			movedOff := column(t, offLicense, "updated_at") != column(t, before["off-license"], "updated_at")
			movedOn := column(t, onLicense, "updated_at") != column(t, before["on-license"], "updated_at")
			if movedOff != movedOn {
				t.Errorf("%s: org_licenses updated_at moved off %v, on %v", c.name, movedOff, movedOn)
			}
		}
		if n := tierauth.Intents(w.ctx, t, w.env.Admin, ids["on"]); len(n) > 0 && !n[len(n)-1].Delivered {
			t.Errorf("%s: the on side's intent is not delivered: %+v", c.name, n)
		}
	}
}

// The flip hazard the card gate (backlog 0) controls: an intent left pending, the switch turned off and a direct write,
// the switch on again: the stale intent applies over the direct write.
func TestFlipOffWithAPendingIntentReplaysItOnFlipOn(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "community", strp("stripe"))
	w.w3(t, w.on, id, "enterprise")
	w.w3(t, w.off, id, "team")
	if tier, _ := w.env.Tier(w.ctx, t, id); tier != "team" {
		t.Fatalf("the direct write: tier %s, want team", tier)
	}
	w.deliverLater(t, id)
	if tier, _ := w.env.Tier(w.ctx, t, id); tier != "enterprise" {
		t.Fatalf("after the flip back on: tier %s; the pending intent (enterprise) applies over the direct write, which is why the gate needs a backlog of 0", tier)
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

// notifyTierOf is orgTier's answer as text: nil is "<nil>".
func notifyTierOf(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// The notification reader sees the tier the pending intents leave, not the organizations row that lags: a pending
// intent to community (auth-service down) over a stored team row reads community; once delivered the row agrees.
func TestNotificationTierReadsTheNewestIntentNotTheLaggingRow(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	w.recordAdmin(t, id, "community", "stripe")
	if got := notifyTierOf(w.on.orgTier(w.ctx, id.String())); got != "community" {
		t.Fatalf("orgTier = %s, want community (the newest pending intent; the row still says team)", got)
	}
	w.deliverLater(t, id)
	if tier, _ := w.env.Tier(w.ctx, t, id); tier != "community" {
		t.Fatalf("delivered row tier %s, want community", tier)
	}
	if got := notifyTierOf(w.on.orgTier(w.ctx, id.String())); got != "community" {
		t.Fatalf("orgTier after delivery = %s, want community", got)
	}
}

// subscription.deleted records a community intent before its notification reads the tier: with delivery pending the
// switch-on read is community, as the switch-off read is after its own write.
func TestNotificationTierDeletedReadsTheSyncIntentNotTheRow(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	on := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	off := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	w.w2(t, w.on, on)
	w.w2(t, w.off, off)
	if tier, _ := w.env.Tier(w.ctx, t, on); tier != "team" {
		t.Fatalf("switch-on row tier %s, want team (delivery pending)", tier)
	}
	if got := notifyTierOf(w.off.orgTier(w.ctx, off.String())); got != "community" {
		t.Fatalf("switch-off orgTier = %s, want community", got)
	}
	if got := notifyTierOf(w.on.orgTier(w.ctx, on.String())); got != "community" {
		t.Fatalf("switch-on orgTier = %s, want community (the pending community intent; the row still says team)", got)
	}
}

// Switch off: the notification reads the row and records and reads no intent.
func TestNotificationTierSwitchOffReadsStoredRow(t *testing.T) {
	w := newTierWorld(t)
	id := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	if got := notifyTierOf(w.off.orgTier(w.ctx, id.String())); got != "team" {
		t.Fatalf("orgTier = %s, want team", got)
	}
	if n := w.intentCount(t); n != 0 {
		t.Fatalf("%d intents, want 0", n)
	}
}

// Switch on with nothing pending: the row.
func TestNotificationTierNoPendingIntentEqualsStoredRow(t *testing.T) {
	w := newTierWorld(t)
	id := tierOrg(w.ctx, t, w.env, "team", strp("stripe"))
	if got := notifyTierOf(w.on.orgTier(w.ctx, id.String())); got != "team" {
		t.Fatalf("orgTier = %s, want team", got)
	}
}

// An empty tier and a missing organization read nil, switch off and on.
func TestNotificationTierEmptyOrMissingIsNil(t *testing.T) {
	w := newTierWorld(t)
	empty := tierOrg(w.ctx, t, w.env, "", strp("stripe"))
	for name, h := range map[string]handlers{"off": w.off, "on": w.on} {
		if got := notifyTierOf(h.orgTier(w.ctx, empty.String())); got != "<nil>" {
			t.Errorf("%s: empty tier orgTier = %s, want nil", name, got)
		}
		if got := notifyTierOf(h.orgTier(w.ctx, uuid.NewString())); got != "<nil>" {
			t.Errorf("%s: missing org orgTier = %s, want nil", name, got)
		}
	}
}

// The notification read's transaction ends before it returns: the organization's intent lock is free, and the event's
// own transaction (the next writer of the same request) takes it and records its intent within the bound.
func TestNotificationTierReadReleasesTheOrgLockBeforeTheEventTx(t *testing.T) {
	w := newTierWorld(t)
	w.applier.Set(true, 0)
	id := tierOrg(w.ctx, t, w.env, "community", strp("stripe"))
	ctx, cancel := context.WithTimeout(w.ctx, 20*time.Second)
	defer cancel()
	if got := notifyTierOf(w.on.orgTier(ctx, id.String())); got != "community" {
		t.Fatalf("orgTier = %s, want community", got)
	}
	tx, err := w.env.Admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var free bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended('org_tier_intent:' || $1::text, 0))`, id).Scan(&free); err != nil {
		t.Fatal(err)
	}
	if !free {
		t.Fatal("the organization's intent lock is still held after the notification read")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	timed := *w
	timed.ctx = ctx
	timed.w1(t, w.on, id)
	if intents := tierauth.Intents(ctx, t, w.env.Admin, id); len(intents) != 1 || intents[0].Source != "stripe" || intents[0].Tier != "team" {
		t.Fatalf("intents %+v, want one Stripe team intent from the event's transaction", intents)
	}
}
