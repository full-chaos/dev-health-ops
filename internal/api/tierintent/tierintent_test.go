package tierintent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
)

type stateDB struct {
	sqls      []string
	found     bool
	managedBy *string
	tier      *string
	pending   [][3]*string // tier, managed_by, source
}

func (d *stateDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	d.sqls = append(d.sqls, sql)
	return pgconn.CommandTag{}, nil
}

func (d *stateDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	d.sqls = append(d.sqls, sql)
	return stateRow{d}
}

type stateRow struct{ d *stateDB }

func (r stateRow) Scan(dest ...any) error {
	if !r.d.found {
		return pgx.ErrNoRows
	}
	*dest[0].(**string), *dest[1].(**string) = r.d.managedBy, r.d.tier
	var tiers, sources []string
	var managed []*string
	for _, p := range r.d.pending {
		tiers, managed, sources = append(tiers, *p[0]), append(managed, p[1]), append(sources, *p[2])
	}
	*dest[2].(*[]string), *dest[3].(*[]*string), *dest[4].(*[]string) = tiers, managed, sources
	*dest[5].(*int64) = int64(len(r.d.pending))
	return nil
}

func s(v string) *string { return &v }

func show(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// The effective state is the row with each pending intent applied in order under auth-service's rule: an admin intent
// sets the tier and managed_by, a Stripe intent sets the tier unless managed_by is manual (as it stands after the
// intents before it). The intent lock is taken before the read; no row is not found.
func TestEffectiveStateFoldsThePendingIntentsUnderAuthsRule(t *testing.T) {
	stripe, admin := s(SourceStripe), s(SourceAdmin)
	for name, c := range map[string]struct {
		db            stateDB
		tier, managed string
	}{
		"no intents":                       {stateDB{found: true, managedBy: s("stripe"), tier: s("team")}, "team", "stripe"},
		"stripe intent on a stripe org":    {stateDB{found: true, managedBy: s("stripe"), tier: s("team"), pending: [][3]*string{{s("enterprise"), nil, stripe}}}, "enterprise", "stripe"},
		"stripe intent on a manual org":    {stateDB{found: true, managedBy: s("manual"), tier: s("team"), pending: [][3]*string{{s("community"), nil, stripe}}}, "team", "manual"},
		"stripe intent on a NULL managed":  {stateDB{found: true, tier: s("team"), pending: [][3]*string{{s("community"), nil, stripe}}}, "community", ""},
		"admin manual then stripe":         {stateDB{found: true, managedBy: s("stripe"), tier: s("community"), pending: [][3]*string{{s("team"), s("manual"), admin}, {s("enterprise"), nil, stripe}}}, "team", "manual"},
		"admin stripe frees a manual org":  {stateDB{found: true, managedBy: s("manual"), tier: s("team"), pending: [][3]*string{{s("community"), s("stripe"), admin}, {s("enterprise"), nil, stripe}}}, "enterprise", "stripe"},
		"the newest pending intent counts": {stateDB{found: true, managedBy: s("stripe"), tier: s("community"), pending: [][3]*string{{s("team"), nil, stripe}, {s("enterprise"), nil, stripe}}}, "enterprise", "stripe"},
	} {
		got, err := Begin(context.Background(), &c.db, uuid.New())
		if err != nil || !got.Found || show(got.Tier) != c.tier || show(got.ManagedBy) != c.managed {
			t.Errorf("%s: state %v tier %s managed_by %s (%v), want tier %s managed_by %s", name, got.Found, show(got.Tier), show(got.ManagedBy), err, c.tier, c.managed)
		}
		if got.NewestPending != int64(len(c.db.pending)) {
			t.Errorf("%s: newest pending seq %d, want %d (read in the same statement as the fold)", name, got.NewestPending, len(c.db.pending))
		}
		if len(c.db.sqls) != 2 || c.db.sqls[0] != lockSQL || c.db.sqls[1] != stateSQL {
			t.Errorf("%s: statements %q, want the lock then the state read", name, c.db.sqls)
		}
	}
	none := &stateDB{}
	if got, err := Begin(context.Background(), none, uuid.New()); err != nil || got.Found {
		t.Fatalf("no row: %+v %v", got, err)
	}
	if !strings.Contains(stateSQL, "i.delivered_at IS NULL AND i.dead_lettered_at IS NULL") || !strings.Contains(stateSQL, "ORDER BY i.intent_seq") {
		t.Fatalf("the state read does not take the pending intents in order: %s", stateSQL)
	}
	if !strings.Contains(stateSQL, "COALESCE(max(i.intent_seq), 0)") {
		t.Fatalf("the state read does not carry the newest pending seq: %s", stateSQL)
	}
	if !strings.Contains(lockSQL, "pg_advisory_xact_lock") {
		t.Fatalf("the intent lock is not a transaction lock: %s", lockSQL)
	}
}

// A transient failure waits 30 s doubling per earlier failure, at most 10 minutes.
func TestBackoffDoublesFrom30SecondsToATenMinuteCap(t *testing.T) {
	for attempts, want := range map[int]time.Duration{0: 30 * time.Second, 1: time.Minute, 2: 2 * time.Minute, 3: 4 * time.Minute,
		4: 8 * time.Minute, 5: 10 * time.Minute, 40: 10 * time.Minute} {
		if got := backoff(attempts); got != want {
			t.Errorf("backoff(%d) = %v, want %v", attempts, got, want)
		}
	}
}

// The class stored on the intent and logged names the status, never the answer text.
func TestErrorClassNamesTheStatusNotTheAnswer(t *testing.T) {
	for want, err := range map[string]error{
		"refused_400":                        &orgreactivate.TierRefusedError{Status: 400, Reason: "malformed"},
		"refused_403":                        &orgreactivate.TierRefusedError{Status: 403},
		"refused_404_organization_not_found": &orgreactivate.TierRefusedError{Status: 404, Reason: "organization_not_found"},
		"refused_404_not_mounted":            &orgreactivate.TierRefusedError{Status: 404},
		"refused_409":                        &orgreactivate.TierRefusedError{Status: 409, Reason: "state_changed"},
		"refused_429":                        &orgreactivate.TierRefusedError{Status: 429},
		"refused_other":                      &orgreactivate.TierRefusedError{Status: 401},
		"unavailable":                        fmt.Errorf("%w: secret-looking answer text", orgreactivate.ErrUnavailable),
		"other":                              errors.New("x"),
	} {
		if got := errorClass(err); got != want {
			t.Errorf("errorClass(%v) = %q, want %q", err, got, want)
		}
	}
}

// The backlog gauges are registered and read 0 while no delivery loop has counted (the switch off): present at 0, not
// absent.
func TestIntentGaugesEmitZeroWithTheSwitchOff(t *testing.T) {
	pendingGauge.Store(0)
	deadLetteredGauge.Store(0)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	if err := registerGauges(provider.Meter("test")); err != nil {
		t.Fatal(err)
	}
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			if !ok || len(gauge.DataPoints) != 1 || gauge.DataPoints[0].Attributes.Len() != 0 {
				t.Fatalf("%s: data %+v, want one unlabelled int64 point", m.Name, m.Data)
			}
			seen[m.Name] = gauge.DataPoints[0].Value
		}
	}
	for _, name := range []string{"devhealth_api_org_tier_intents_pending", "devhealth_api_org_tier_intents_dead_lettered"} {
		if value, ok := seen[name]; !ok || value != 0 {
			t.Errorf("%s: present %v value %d, want present at 0", name, ok, value)
		}
	}
}

// The loop's batch takes each organization's oldest undelivered intent (the head step sends), keeps the heads that are
// not dead-lettered and are due, and only then orders and limits: a blocked organization takes no place in the batch.
func TestDueOrgsReadsEachOrganizationsHeadBeforeTheLimit(t *testing.T) {
	heads, filter, ok := strings.Cut(dueOrgsSQL, ") heads")
	if !ok {
		t.Fatalf("the batch read has no per-organization head sub-select: %s", dueOrgsSQL)
	}
	for _, part := range []string{"DISTINCT ON (org_id)", "WHERE delivered_at IS NULL ORDER BY org_id, intent_seq"} {
		if !strings.Contains(heads, part) {
			t.Errorf("the head sub-select lacks %q: %s", part, heads)
		}
	}
	if strings.Contains(heads, "dead_lettered_at IS NULL") || strings.Contains(heads, "next_attempt_at <=") {
		t.Errorf("the head sub-select filters before it picks the head: %s", heads)
	}
	for _, part := range []string{"WHERE dead_lettered_at IS NULL AND (next_attempt_at IS NULL OR next_attempt_at <= $1)", "ORDER BY created_at, org_id LIMIT $2"} {
		if !strings.Contains(filter, part) {
			t.Errorf("the batch read does not filter, order and limit the heads with %q: %s", part, filter)
		}
	}
}
