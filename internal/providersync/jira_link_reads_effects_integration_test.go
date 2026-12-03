//go:build integration

package providersync

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// The work_item_link_reads markers over the migrated table (CHAOS-14835): a real write reads back exact, a newer
// stored read of the same key is another run's (conflict), a foreign organization's row is refused before the write,
// and the reader's max(read_at) per item gives the newest read and no row for an item never read.
func TestJiraLinkReadsWriteReadbackAndReaderMax(t *testing.T) {
	ctx, conn := newWorkItemEffectsConn(t)
	claim := nativeTestClaim("jira", "work-items")
	sink := JiraAtlassianClickHouseEffects{
		Lease:     providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }),
		LinkReads: JiraLinkReadsClickHouseAdapter{Conn: conn},
	}
	first := time.Date(2026, 8, 10, 12, 0, 0, 123456789, time.UTC)
	effectAt := func(orgID string, at time.Time) EffectBatch {
		t.Helper()
		raw, err := json.Marshal(jiraWorkItemLinkReadRow{
			OrgID: orgID, Provider: "jira", WorkItemID: "jira:OPS-301", LinkKind: jiraDevStatusLinkKind, ReadAt: at,
		})
		if err != nil {
			t.Fatal(err)
		}
		effect, err := BuildEffectBatch("work_item_link_reads", EffectReadbackRequired, []json.RawMessage{raw})
		if err != nil {
			t.Fatal(err)
		}
		return effect
	}

	older := effectAt(claim.OrgID, first)
	if inspection, err := sink.InspectEffect(ctx, claim, older); err != nil || inspection != EffectAbsent {
		t.Fatalf("before the write: inspection=%s err=%v, want absent", inspection, err)
	}
	if err := sink.WriteEffect(ctx, claim, older); err != nil {
		t.Fatal(err)
	}
	if inspection, err := sink.InspectEffect(ctx, claim, older); err != nil || inspection != EffectExact {
		t.Fatalf("after the write: inspection=%s err=%v, want exact", inspection, err)
	}
	newer := effectAt(claim.OrgID, first.Add(time.Hour))
	if err := sink.WriteEffect(ctx, claim, newer); err != nil {
		t.Fatal(err)
	}
	if inspection, err := sink.InspectEffect(ctx, claim, older); err != nil || inspection != EffectConflict {
		t.Fatalf("older run after a newer read: inspection=%s err=%v, want conflict", inspection, err)
	}
	if err := sink.WriteEffect(ctx, claim, effectAt("org-other", first)); !errors.Is(err, ErrInvalidConfiguration) {
		t.Fatalf("foreign organization row: err=%v, want ErrInvalidConfiguration", err)
	}

	reads := map[string]time.Time{}
	rows, err := conn.Query(ctx, `SELECT work_item_id, max(read_at) FROM work_item_link_reads
WHERE org_id = ? AND link_kind = ? AND work_item_id IN ? GROUP BY work_item_id`,
		claim.OrgID, jiraDevStatusLinkKind, []string{"jira:OPS-301", "jira:OPS-302"})
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id   string
			read time.Time
		)
		if err := rows.Scan(&id, &read); err != nil {
			t.Fatal(err)
		}
		reads[id] = read.UTC()
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := clickHouseMillis(first.Add(time.Hour)); len(reads) != 1 || !reads["jira:OPS-301"].Equal(want) {
		t.Fatalf("reader max(read_at)=%v, want only jira:OPS-301 at %v (jira:OPS-302 never read: no row)", reads, want)
	}
}
