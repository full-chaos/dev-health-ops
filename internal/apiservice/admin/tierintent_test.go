package admin

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
)

// tierDB is go-api's database for the admin tier write: the organization row (tier, managed_by), its pending intents,
// and a transaction that records every statement. An intent it records becomes pending.
type tierDB struct {
	tier, managedBy string
	pending         [][3]*string // tier, managed_by, source
	sqls            []string
	intents         [][3]any // tier, managed_by, source of each recorded intent
	licenses        [][2]any // tier, managed_by of each org_licenses lockstep
	commits         int
}

func (d *tierDB) Begin(context.Context) (pgx.Tx, error) {
	d.sqls = append(d.sqls, "BEGIN")
	return &tierTx{d: d}, nil
}

func (d *tierDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	d.sqls = append(d.sqls, oneLine(sql))
	return pgconn.CommandTag{}, nil
}

func (d *tierDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errNoWrite
}

func (d *tierDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	d.sqls = append(d.sqls, oneLine(sql))
	return tierOrgRow{d}
}

func oneLine(sql string) string { return strings.Join(strings.Fields(sql), " ") }

type tierOrgRow struct{ d *tierDB }

func (r tierOrgRow) Scan(dest ...any) error {
	now := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)
	*dest[0].(*uuid.UUID) = uuid.MustParse(validUUID)
	*dest[1].(*string), *dest[2].(*string) = "slug", "name"
	*dest[3].(**string) = nil
	*dest[4].(*[]byte) = []byte("{}")
	*dest[5].(*string), *dest[6].(*string) = r.d.tier, r.d.managedBy
	*dest[7].(*bool) = true
	*dest[8].(*time.Time), *dest[9].(*time.Time) = now, now
	return nil
}

// tierTx is the write transaction: only the statements the tier write sends are served.
type tierTx struct {
	pgx.Tx
	d *tierDB
}

func (tx *tierTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.d.sqls = append(tx.d.sqls, oneLine(sql))
	if strings.HasPrefix(oneLine(sql), "UPDATE org_licenses") {
		tx.d.licenses = append(tx.d.licenses, [2]any{args[1], args[2]})
	}
	return pgconn.CommandTag{}, nil
}

func (tx *tierTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	line := oneLine(sql)
	tx.d.sqls = append(tx.d.sqls, line)
	switch {
	case strings.HasPrefix(line, "SELECT o.managed_by, o.tier"):
		return tierStateRow{tx.d}
	case strings.HasPrefix(line, "INSERT INTO organization_tier_intents"):
		tx.d.intents = append(tx.d.intents, [3]any{args[1], args[2], args[3]})
		return seqRow(int64(len(tx.d.intents)))
	}
	return seqRow(-1)
}

func (tx *tierTx) Commit(context.Context) error {
	tx.d.commits++
	tx.d.sqls = append(tx.d.sqls, "COMMIT")
	return nil
}

func (tx *tierTx) Rollback(context.Context) error { return nil }

type tierStateRow struct{ d *tierDB }

func (r tierStateRow) Scan(dest ...any) error {
	tier, managed := r.d.tier, r.d.managedBy
	*dest[0].(**string), *dest[1].(**string) = &managed, &tier
	var tiers, sources []string
	var managedBy []*string
	for _, p := range r.d.pending {
		tiers, managedBy, sources = append(tiers, *p[0]), append(managedBy, p[1]), append(sources, *p[2])
	}
	*dest[2].(*[]string), *dest[3].(*[]*string), *dest[4].(*[]string) = tiers, managedBy, sources
	*dest[5].(*int64) = int64(len(r.d.pending))
	return nil
}

type seqRow int64

func (r seqRow) Scan(dest ...any) error {
	if r < 0 {
		return errNoWrite
	}
	*dest[0].(*int64) = int64(r)
	return nil
}

// fakeDelivery answers outcome and, on Applied, applies the newest intent to the row as auth-service would.
type fakeDelivery struct {
	d       *tierDB
	outcome tierintent.Outcome
	calls   []int64
}

func (f *fakeDelivery) Deliver(_ context.Context, org uuid.UUID, seq int64) (tierintent.Outcome, error) {
	f.calls = append(f.calls, seq)
	if f.outcome == tierintent.Applied && len(f.d.intents) > 0 {
		last := f.d.intents[len(f.d.intents)-1]
		f.d.tier, f.d.managedBy = last[0].(string), *last[1].(*string)
	} else if f.outcome == tierintent.Applied && len(f.d.pending) > 0 {
		last := f.d.pending[len(f.d.pending)-1]
		f.d.tier, f.d.managedBy = *last[0], *last[1]
	}
	return f.outcome, nil
}

func tierHandlers(d *tierDB, delivery *fakeDelivery, owned bool) *handlers {
	h := &handlers{store: pgStore{Pool: d}, tierIntents: delivery, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if owned {
		h.orgWriter = &fakeOrgWritesClient{log: &orderLog{}}
	}
	return h
}

func hasStatement(sqls []string, prefix string) bool {
	for _, sql := range sqls {
		if strings.HasPrefix(sql, prefix) {
			return true
		}
	}
	return false
}

// With the switch off the PATCH's tier is today's write: the one row read, then updateOrganization's transaction; no
// intent lock, no intent, no delivery.
func TestAdminTierPatchWithTheSwitchOffKeepsTodaysWrite(t *testing.T) {
	log := &orderLog{}
	db := &reactivationDB{log: log, found: true, active: true}
	h := newLifecycleHandlers(db, nil, nil)
	delivery := &fakeDelivery{d: &tierDB{}}
	h.tierIntents = delivery
	patchOrg(h, `{"tier": "enterprise"}`)
	if len(db.sqls) != 2 || !strings.HasPrefix(db.sqls[0], "SELECT id, slug, name, description, settings, tier, managed_by, is_active, created_at, updated_at FROM organizations WHERE id = $1") ||
		db.sqls[1] != "BEGIN" {
		t.Fatalf("database calls = %q, want the organization read and then updateOrganization's BEGIN", db.sqls)
	}
	if len(delivery.calls) != 0 {
		t.Fatalf("switch off delivered intents %v", delivery.calls)
	}
}

// With the switch on a tier change is an admin intent: under the organization's intent lock, the effective state read,
// one intent (source admin, the tier, managed_by as updateOrganization derives it), the org_licenses lockstep, one
// commit, then the delivery of that sequence; go-api sends no UPDATE of organizations. A tier and managed_by equal to
// the effective ones record and deliver nothing.
func TestAdminTierPatchWithTheSwitchOnRecordsAnAdminIntent(t *testing.T) {
	for _, c := range []struct {
		tier, managed string
		want          [3]string
	}{{"enterprise", "manual", [3]string{"enterprise", "manual", "admin"}}, {"community", "stripe", [3]string{"community", "stripe", "admin"}}} {
		start := "team"
		db := &tierDB{tier: start, managedBy: "manual"}
		delivery := &fakeDelivery{d: db, outcome: tierintent.Applied}
		code, text := patchOrg(tierHandlers(db, delivery, true), `{"tier": "`+c.tier+`"}`)
		if code != http.StatusOK || !strings.Contains(text, `"tier":"`+c.tier+`"`) {
			t.Fatalf("%s: answer %d %s", c.tier, code, text)
		}
		if len(db.intents) != 1 || db.intents[0][0] != c.want[0] || *db.intents[0][1].(*string) != c.want[1] || db.intents[0][2] != c.want[2] {
			t.Fatalf("%s: intents %v, want one %v", c.tier, db.intents, c.want)
		}
		if len(db.licenses) != 1 || db.licenses[0][0] != c.tier || db.licenses[0][1] != c.managed {
			t.Fatalf("%s: org_licenses lockstep %v, want (%s, %s)", c.tier, db.licenses, c.tier, c.managed)
		}
		if db.commits != 1 || len(delivery.calls) != 1 || delivery.calls[0] != 1 {
			t.Fatalf("%s: commits %d, deliveries %v; want one commit, then seq 1 delivered", c.tier, db.commits, delivery.calls)
		}
		if hasStatement(db.sqls, "UPDATE organizations") {
			t.Fatalf("%s: go-api wrote organizations with the switch on: %q", c.tier, db.sqls)
		}
		order := []string{"BEGIN", "SELECT pg_advisory_xact_lock", "SELECT o.managed_by, o.tier", "INSERT INTO organization_tier_intents", "UPDATE org_licenses", "COMMIT"}
		at := 0
		for _, sql := range db.sqls {
			if at < len(order) && strings.HasPrefix(sql, order[at]) {
				at++
			}
		}
		if at != len(order) {
			t.Fatalf("%s: statements %q, want in order %q", c.tier, db.sqls, order)
		}
	}
	db := &tierDB{tier: "enterprise", managedBy: "manual"}
	delivery := &fakeDelivery{d: db, outcome: tierintent.Applied}
	if code, _ := patchOrg(tierHandlers(db, delivery, true), `{"tier": "enterprise"}`); code != http.StatusOK || len(db.intents) != 0 || len(delivery.calls) != 0 {
		t.Fatalf("same tier: answer %d, intents %v, deliveries %v; want 200 and nothing", code, db.intents, delivery.calls)
	}
	// The effective state counts a pending intent: a PATCH back to the row's tier while a change is pending is a change.
	pendingTier, manual, admin := "community", "stripe", tierintent.SourceAdmin
	db = &tierDB{tier: "enterprise", managedBy: "manual", pending: [][3]*string{{&pendingTier, &manual, &admin}}}
	delivery = &fakeDelivery{d: db, outcome: tierintent.Pending}
	if code, _ := patchOrg(tierHandlers(db, delivery, true), `{"tier": "enterprise"}`); code != http.StatusOK || len(db.intents) != 1 {
		t.Fatalf("back to the row's tier over a pending intent: answer %d, intents %v; want one intent", code, db.intents)
	}
}

// The PATCH answer follows the intent: applied, 200 with the new tier; not delivered yet (auth-service down), 200 with
// the row as stored (the old tier; the loop applies it); dead-lettered, 503 "Tier change recorded but not applied".
func TestAdminTierPatchAnswerUnderTheSwitch(t *testing.T) {
	for name, c := range map[string]struct {
		outcome tierintent.Outcome
		code    int
		body    string
	}{
		"applied":       {tierintent.Applied, http.StatusOK, `"tier":"enterprise"`},
		"pending":       {tierintent.Pending, http.StatusOK, `"tier":"team"`},
		"dead-lettered": {tierintent.DeadLettered, http.StatusServiceUnavailable, `{"detail":"Tier change recorded but not applied"}`},
	} {
		db := &tierDB{tier: "team", managedBy: "manual"}
		code, text := patchOrg(tierHandlers(db, &fakeDelivery{d: db, outcome: c.outcome}, true), `{"tier": "enterprise"}`)
		if code != c.code || !strings.Contains(text, c.body) {
			t.Errorf("%s: answer %d %s, want %d %s", name, code, text, c.code, c.body)
		}
	}
}

// A PATCH that repeats the tier of the organization's newest pending intent records nothing, but it still answers for
// that intent: delivered through the same path, so a dead letter in front of it is 503, never a silent 200.
func TestAdminTierPatchBehindADeadLetterIsNot200(t *testing.T) {
	pendingTier, manual, admin := "enterprise", "manual", tierintent.SourceAdmin
	db := &tierDB{tier: "team", managedBy: "manual", pending: [][3]*string{{&pendingTier, &manual, &admin}}}
	delivery := &fakeDelivery{d: db, outcome: tierintent.DeadLettered}
	code, text := patchOrg(tierHandlers(db, delivery, true), `{"tier": "enterprise"}`)
	if code != http.StatusServiceUnavailable || !strings.Contains(text, `{"detail":"Tier change recorded but not applied"}`) {
		t.Fatalf("repeat behind a dead letter: answer %d %s, want 503 Tier change recorded but not applied", code, text)
	}
	if len(delivery.calls) != 1 || delivery.calls[0] != 1 || len(db.intents) != 0 || db.commits != 0 || hasStatement(db.sqls, "UPDATE") {
		t.Fatalf("deliveries %v, intents %v, commits %d, statements %q; want seq 1 delivered, nothing recorded or written",
			delivery.calls, db.intents, db.commits, db.sqls)
	}
}

// The same repeat follows the newest pending intent's outcome: waiting (auth down or a backoff) answers 200 with the
// stored row, applied answers 200 with the new tier.
func TestAdminTierPatchRepeatOverPendingFollowsTheOutcome(t *testing.T) {
	for name, c := range map[string]struct {
		outcome tierintent.Outcome
		body    string
	}{
		"pending": {tierintent.Pending, `"tier":"team"`},
		"applied": {tierintent.Applied, `"tier":"enterprise"`},
	} {
		pendingTier, manual, admin := "enterprise", "manual", tierintent.SourceAdmin
		db := &tierDB{tier: "team", managedBy: "manual", pending: [][3]*string{{&pendingTier, &manual, &admin}}}
		delivery := &fakeDelivery{d: db, outcome: c.outcome}
		code, text := patchOrg(tierHandlers(db, delivery, true), `{"tier": "enterprise"}`)
		if code != http.StatusOK || !strings.Contains(text, c.body) || len(delivery.calls) != 1 || delivery.calls[0] != 1 || len(db.intents) != 0 {
			t.Errorf("%s: answer %d %s, deliveries %v, intents %v; want 200 %s, seq 1 delivered, nothing recorded", name, code, text, delivery.calls, db.intents, c.body)
		}
	}
}

// The no-op PATCH takes the newest pending seq from the state read itself: no statement follows it before the answer
// (a second read leaves a window in which the delivery's dead letter commits between the two, CHAOS-14949).
func TestAdminTierPatchNoOpTakesTheNewestPendingFromTheStateRead(t *testing.T) {
	pendingTier, manual, admin := "enterprise", "manual", tierintent.SourceAdmin
	db := &tierDB{tier: "team", managedBy: "manual", pending: [][3]*string{{&pendingTier, &manual, &admin}}}
	delivery := &fakeDelivery{d: db, outcome: tierintent.DeadLettered}
	if code, _ := patchOrg(tierHandlers(db, delivery, true), `{"tier": "enterprise"}`); code != http.StatusServiceUnavailable {
		t.Fatalf("answer %d, want 503", code)
	}
	state := -1
	for i, sql := range db.sqls {
		if strings.HasPrefix(sql, "SELECT o.managed_by, o.tier") {
			state = i
		}
	}
	if state < 0 {
		t.Fatalf("no state read in %q", db.sqls)
	}
	for _, sql := range db.sqls[state+1:] {
		if strings.HasPrefix(sql, "SELECT") || strings.HasPrefix(sql, "INSERT") || strings.HasPrefix(sql, "UPDATE") {
			t.Fatalf("statement %q after the state read: the no-op arm must read nothing more", sql)
		}
	}
	if len(delivery.calls) != 1 || delivery.calls[0] != 1 {
		t.Fatalf("deliveries %v, want the newest pending seq 1", delivery.calls)
	}
}

// With the switch on, a tier outside community, team and enterprise answers 400 before anything is written: no intent,
// no org_licenses write, no commit, no delivery, no auth-service call (auth refuses it, and the dead letter holds the
// organization's later intents).
func TestAdminTierPatchRefusesAnUnknownTierUnderTheSwitch(t *testing.T) {
	for name, body := range map[string]string{
		"unknown":     `{"tier": "platinum"}`,
		"empty":       `{"tier": ""}`,
		"case":        `{"tier": "Enterprise"}`,
		"with a name": `{"name": "N", "tier": "platinum"}`,
	} {
		db := &tierDB{tier: "team", managedBy: "manual"}
		delivery := &fakeDelivery{d: db, outcome: tierintent.DeadLettered}
		h := tierHandlers(db, delivery, true)
		code, text := patchOrg(h, body)
		if code != http.StatusBadRequest || !strings.Contains(text, `{"detail":"Invalid tier"}`) {
			t.Errorf("%s: answer %d %s, want 400 Invalid tier", name, code, text)
		}
		if len(db.intents) != 0 || len(db.licenses) != 0 || db.commits != 0 || len(delivery.calls) != 0 ||
			hasStatement(db.sqls, "INSERT INTO organization_tier_intents") || hasStatement(db.sqls, "UPDATE org_licenses") {
			t.Errorf("%s: intents %v, licenses %v, commits %d, deliveries %v, statements %q; want nothing written", name,
				db.intents, db.licenses, db.commits, delivery.calls, db.sqls)
		}
		if writer := h.orgWriter.(*fakeOrgWritesClient); writer.admins != 0 {
			t.Errorf("%s: %d admin-update calls to auth-service, want none", name, writer.admins)
		}
	}
}

// Every known tier still records under the switch (the three of auth's tier apply).
func TestAdminTierPatchKnownTiersRecordUnderTheSwitch(t *testing.T) {
	for _, tier := range []string{"community", "team", "enterprise"} {
		db := &tierDB{tier: "other", managedBy: "manual"}
		delivery := &fakeDelivery{d: db, outcome: tierintent.Applied}
		if code, text := patchOrg(tierHandlers(db, delivery, true), `{"tier": "`+tier+`"}`); code != http.StatusOK || len(db.intents) != 1 {
			t.Errorf("%s: answer %d %s, intents %v; want 200 and one intent", tier, code, text, db.intents)
		}
	}
}

// Flag off (prod today) is unchanged: an unknown tier is today's write, not a refusal (CHAOS-14997 holds that decision).
func TestAdminTierPatchUnknownTierWithTheSwitchOffKeepsTodaysWrite(t *testing.T) {
	log := &orderLog{}
	db := &reactivationDB{log: log, found: true, active: true}
	h := newLifecycleHandlers(db, nil, nil)
	delivery := &fakeDelivery{d: &tierDB{}}
	h.tierIntents = delivery
	if code, text := patchOrg(h, `{"tier": "platinum"}`); code == http.StatusBadRequest {
		t.Fatalf("switch off answered %d %s, want today's write", code, text)
	}
	if len(db.sqls) != 2 || db.sqls[1] != "BEGIN" || len(delivery.calls) != 0 {
		t.Fatalf("database calls = %q, deliveries %v, want the organization read and updateOrganization's BEGIN", db.sqls, delivery.calls)
	}
}

// Which answer wins when the tier is unknown: a body shape error is 422 before the tier is read; any later refusal
// (auth-service's name rule, the actor rule) never runs, because the tier is refused before the first auth-service call.
func TestAdminTierPatchUnknownTierAnswerOrder(t *testing.T) {
	for name, c := range map[string]struct {
		body       string
		authErr    error
		code       int
		adminCalls int
	}{
		"tier alone":                    {`{"tier": "platinum"}`, nil, http.StatusBadRequest, 0},
		"tier and a shape error":        {`{"tier": "platinum", "is_active": "x"}`, nil, http.StatusUnprocessableEntity, 0},
		"tier and a non-string name":    {`{"tier": "platinum", "name": 5}`, nil, http.StatusUnprocessableEntity, 0},
		"tier and a name auth refuses":  {`{"tier": "platinum", "name": "N"}`, orgreactivate.ErrNameInvalid, http.StatusBadRequest, 0},
		"known tier, name auth refuses": {`{"tier": "team", "name": "N"}`, orgreactivate.ErrNameInvalid, http.StatusUnprocessableEntity, 1},
	} {
		db := &tierDB{tier: "team", managedBy: "manual"}
		delivery := &fakeDelivery{d: db, outcome: tierintent.Applied}
		h := tierHandlers(db, delivery, true)
		writer := h.orgWriter.(*fakeOrgWritesClient)
		writer.err = c.authErr
		if code, text := patchOrg(h, c.body); code != c.code {
			t.Errorf("%s: answer %d %s, want %d", name, code, text, c.code)
		}
		if writer.admins != c.adminCalls || len(db.intents) != 0 || db.commits != 0 {
			t.Errorf("%s: admin-update calls %d, intents %v, commits %d; want %d calls and nothing written", name, writer.admins, db.intents, db.commits, c.adminCalls)
		}
	}
}

// drainingDelivery answers outcome for seq after it has also applied a later intent of the organization: the row then
// holds later.
type drainingDelivery struct {
	d       *tierDB
	later   string
	outcome tierintent.Outcome
	calls   []int64
}

func (f *drainingDelivery) Deliver(_ context.Context, _ uuid.UUID, seq int64) (tierintent.Outcome, error) {
	f.calls = append(f.calls, seq)
	f.d.tier = f.later
	return f.outcome, nil
}

// An applied PATCH answers the tier of the intent it selected, not the row after its delivery: the same delivery can
// apply a later intent of the organization, and the row then holds the later tier. A repeat over a Stripe intent the
// fold skips (the organization is managed manually) selects that intent's seq and still owes the folded tier.
func TestAdminTierPatchAppliedAnswersTheTierOfItsOwnIntent(t *testing.T) {
	enterprise, team, manual, admin, stripe := "enterprise", "team", "manual", tierintent.SourceAdmin, tierintent.SourceStripe
	for _, c := range []struct {
		name    string
		pending [][3]*string
		later   string
		seq     int64
		intents int
	}{
		{"recorded intent, a later intent drained after it", nil, "community", 1, 1},
		{"repeat of the pending intent, a later intent drained after it", [][3]*string{{&enterprise, &manual, &admin}}, "community", 1, 0},
		{"repeat over a Stripe intent the fold skips", [][3]*string{{&enterprise, &manual, &admin}, {&team, nil, &stripe}}, "enterprise", 2, 0},
	} {
		db := &tierDB{tier: "team", managedBy: "manual", pending: c.pending}
		h := tierHandlers(db, &fakeDelivery{d: db}, true)
		delivery := &drainingDelivery{d: db, later: c.later, outcome: tierintent.Applied}
		h.tierIntents = delivery
		code, text := patchOrg(h, `{"tier": "enterprise"}`)
		if code != http.StatusOK || !strings.Contains(text, `"tier":"enterprise"`) {
			t.Errorf("%s: answer %d %s; want 200 with tier enterprise (its own intent), not the row after the delivery (%s)", c.name, code, text, c.later)
		}
		if len(delivery.calls) != 1 || delivery.calls[0] != c.seq || len(db.intents) != c.intents {
			t.Errorf("%s: deliveries %v, intents %v; want seq %d delivered and %d intent(s) recorded", c.name, delivery.calls, db.intents, c.seq, c.intents)
		}
	}
}

// A PATCH whose intent waits answers the row as stored, also when another delivery moved it meanwhile.
func TestAdminTierPatchPendingAnswersTheStoredRow(t *testing.T) {
	db := &tierDB{tier: "team", managedBy: "manual"}
	h := tierHandlers(db, &fakeDelivery{d: db}, true)
	h.tierIntents = &drainingDelivery{d: db, later: "community", outcome: tierintent.Pending}
	if code, text := patchOrg(h, `{"tier": "enterprise"}`); code != http.StatusOK || !strings.Contains(text, `"tier":"community"`) {
		t.Fatalf("answer %d %s; want 200 with the stored row (tier community)", code, text)
	}
}

// With the switch off an unknown tier answers 400 before any store call, as with the switch on (CHAOS-14997); the three
// known tiers still reach updateOrganization's transaction.
func TestAdminTierPatchUnknownTierWithTheSwitchOffAnswers400(t *testing.T) {
	for name, body := range map[string]string{
		"unknown":     `{"tier": "platinum"}`,
		"empty":       `{"tier": ""}`,
		"case":        `{"tier": "Enterprise"}`,
		"with a name": `{"name": "N", "tier": "platinum"}`,
	} {
		log := &orderLog{}
		db := &reactivationDB{log: log, found: true, active: true}
		h := newLifecycleHandlers(db, nil, nil)
		delivery := &fakeDelivery{d: &tierDB{}}
		h.tierIntents = delivery
		code, text := patchOrg(h, body)
		if code != http.StatusBadRequest || !strings.Contains(text, `{"detail":"Invalid tier"}`) {
			t.Errorf("%s: answer %d %s, want 400 Invalid tier", name, code, text)
		}
		if len(db.sqls) != 0 || len(delivery.calls) != 0 {
			t.Errorf("%s: database calls %q, deliveries %v; want nothing", name, db.sqls, delivery.calls)
		}
	}
	for _, tier := range []string{"community", "team", "enterprise"} {
		log := &orderLog{}
		db := &reactivationDB{log: log, found: true, active: true}
		h := newLifecycleHandlers(db, nil, nil)
		h.tierIntents = &fakeDelivery{d: &tierDB{}}
		if code, text := patchOrg(h, `{"tier": "`+tier+`"}`); code == http.StatusBadRequest || len(db.sqls) != 2 || db.sqls[1] != "BEGIN" {
			t.Errorf("%s: answer %d %s, database calls %q; want today's write", tier, code, text, db.sqls)
		}
	}
}
