package daily

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	chdriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

// #2276 confirmation-pass P1 (team-lead-required live proof before any fix):
// work_item/work_item_estimate/work_item_state's ComputeFamily loops each
// call one or more Write* functions whose OWN batch.Send() branch already
// reports its true row count on an ambiguous network error (the F1 sweep),
// but the loop only added that count to the running `total` AFTER a
// confirmed success -- discarding the failing write's own truthful count a
// second time. Fixed by moving `total += written` before the error check,
// mirroring work_graph_edges_native_executor.go's established idiom. These
// tests drive the REAL ComputeFamily for all three executors, forcing the
// LAST write in each executor's sequence to fail on its own Send()
// ambiguity, so a revert of the fix would not be caught by any
// helper-only test (wrapWorkItemPartialWrite/wrapWorkItemStatePartialWrite
// direct-call tests elsewhere in this package do not reach this loop at
// all).

// oneWorkItemRow yields exactly one work item shaped to produce a nonzero
// row in every one of work_item/work_item_estimate/work_item_state's
// downstream tables: a COMPLETED item (CompletedAt set, needed for
// ComputeDailyTriplet's CycleTimes -- only completed items produce a
// CycleTimeRecord) with a StoryPoints value (drives estimate coverage) and
// a CreatedAt/CompletedAt both inside the target day's window.
type oneWorkItemRow struct {
	done bool
}

func (rows *oneWorkItemRow) Next() bool {
	if rows.done {
		return false
	}
	rows.done = true
	return true
}
func (rows *oneWorkItemRow) Err() error   { return nil }
func (rows *oneWorkItemRow) Close() error { return nil }
func (rows *oneWorkItemRow) Scan(dest ...any) error {
	if len(dest) != 14 {
		return errors.New("unexpected work_item metrics column count")
	}
	*(dest[0].(*string)) = "wi-1"
	*(dest[1].(*string)) = "github"
	*(dest[2].(*string)) = "done"
	*(dest[3].(*string)) = ""
	*(dest[4].(*string)) = "proj-1"
	*(dest[5].(*string)) = ""
	*(dest[6].(*string)) = "Project One"
	*(dest[7].(*time.Time)) = time.Date(2026, 9, 3, 8, 0, 0, 0, time.UTC)
	completedAt := time.Date(2026, 9, 3, 14, 0, 0, 0, time.UTC)
	*(dest[8].(**time.Time)) = &completedAt
	*(dest[9].(*string)) = "issue"
	*(dest[10].(*[]string)) = []string{"alice"}
	startedAt := time.Date(2026, 9, 3, 9, 0, 0, 0, time.UTC)
	*(dest[11].(**time.Time)) = &startedAt
	*(dest[12].(**time.Time)) = &completedAt
	storyPoints := 3.0
	*(dest[13].(**float64)) = &storyPoints
	return nil
}

// oneWorkItemTransitionRow yields exactly one state transition for "wi-1",
// occurring inside its created/completed window -- work_item_state's
// computeWorkItemStateDurationsForRepo skips any item with zero transitions
// entirely (segmentWorkItemStatuses needs at least one to produce a
// segment), so this is required for that executor's write to be reached at
// all.
type oneWorkItemTransitionRow struct {
	done bool
}

func (rows *oneWorkItemTransitionRow) Next() bool {
	if rows.done {
		return false
	}
	rows.done = true
	return true
}
func (rows *oneWorkItemTransitionRow) Err() error   { return nil }
func (rows *oneWorkItemTransitionRow) Close() error { return nil }
func (rows *oneWorkItemTransitionRow) Scan(dest ...any) error {
	if len(dest) != 4 {
		return errors.New("unexpected work_item transition column count")
	}
	*(dest[0].(*string)) = "wi-1"
	*(dest[1].(*time.Time)) = time.Date(2026, 9, 3, 10, 0, 0, 0, time.UTC)
	*(dest[2].(*string)) = ""
	*(dest[3].(*string)) = "in_progress"
	return nil
}
func (*oneWorkItemTransitionRow) HasData() bool                      { return true }
func (*oneWorkItemTransitionRow) Columns() []string                  { return nil }
func (*oneWorkItemTransitionRow) ColumnTypes() []chdriver.ColumnType { return nil }
func (*oneWorkItemTransitionRow) Totals(...any) error                { return errors.New("no totals") }
func (*oneWorkItemTransitionRow) ScanStruct(any) error               { return errors.New("no rows") }

// emptyWorkItemRelatedRows is a real driver.Rows yielding nothing -- used for
// the state-transitions and team-attributions queries, both legitimately
// empty for this fixture.
type emptyWorkItemRelatedRows struct{}

func (*emptyWorkItemRelatedRows) Next() bool                         { return false }
func (*emptyWorkItemRelatedRows) Scan(...any) error                  { return errors.New("no rows") }
func (*emptyWorkItemRelatedRows) Err() error                         { return nil }
func (*emptyWorkItemRelatedRows) Close() error                       { return nil }
func (*emptyWorkItemRelatedRows) HasData() bool                      { return false }
func (*emptyWorkItemRelatedRows) Columns() []string                  { return nil }
func (*emptyWorkItemRelatedRows) ColumnTypes() []chdriver.ColumnType { return nil }
func (*emptyWorkItemRelatedRows) Totals(...any) error                { return errors.New("no totals") }
func (*emptyWorkItemRelatedRows) ScanStruct(any) error               { return errors.New("no rows") }

func (*oneWorkItemRow) HasData() bool                      { return true }
func (*oneWorkItemRow) Columns() []string                  { return nil }
func (*oneWorkItemRow) ColumnTypes() []chdriver.ColumnType { return nil }
func (*oneWorkItemRow) Totals(...any) error                { return errors.New("no totals") }
func (*oneWorkItemRow) ScanStruct(any) error               { return errors.New("no rows") }

// workItemSendFailingConn dispatches Query() by the text of the reads of
// loadWorkItemScopeRead (one scope, one work item, no row of it in another
// scope, one transition, no attribution row) and PrepareBatch() by table substring, failing Send() only
// for failTable. failQuery fails the first read whose text contains it.
type workItemSendFailingConn struct {
	stubDriverConn
	failTable string
	failQuery string
	targets   []string
	queries   []string
}

var errWorkItemSimulatedRead = errors.New("simulated ClickHouse read failure")

func (conn *workItemSendFailingConn) Query(_ context.Context, query string, _ ...any) (chdriver.Rows, error) {
	conn.queries = append(conn.queries, query)
	if conn.failQuery != "" && strings.Contains(query, conn.failQuery) {
		return nil, errWorkItemSimulatedRead
	}
	switch {
	case strings.Contains(query, "SELECT DISTINCT provider"):
		return &oneWorkItemScopeRow{}, nil
	case strings.Contains(query, "FROM work_item_cycle_times FINAL"):
		// The retraction read: no reopened item.
		return &emptyWorkItemRelatedRows{}, nil
	case query == workItemOrgWinnerReadSQL:
		// The org winner read: the one item has no row in another scope.
		return &emptyWorkItemRelatedRows{}, nil
	case query == workItemCopiesReadSQL:
		// The current-copy read: the item's one copy is the row the day read.
		return &oneWorkItemCopyRow{}, nil
	case strings.Contains(query, "WITH ? AS ids"):
		// The team owner read: no team row.
		return &emptyWorkItemRelatedRows{}, nil
	case strings.Contains(query, "work_items FINAL"):
		return &oneWorkItemScopedRow{}, nil
	case strings.Contains(query, "FROM work_item_transitions"):
		return &oneWorkItemTransitionRow{}, nil
	default:
		return &emptyWorkItemRelatedRows{}, nil
	}
}

// oneWorkItemScopeRow is the scope of oneWorkItemRow's item, as the scope
// read of the partition returns it.
type oneWorkItemScopeRow struct {
	emptyWorkItemRelatedRows
	done bool
}

func (rows *oneWorkItemScopeRow) Next() bool {
	if rows.done {
		return false
	}
	rows.done = true
	return true
}
func (rows *oneWorkItemScopeRow) Scan(dest ...any) error {
	if len(dest) != 5 {
		return errors.New("unexpected work item scope column count")
	}
	*(dest[0].(*string)) = "github"
	*(dest[1].(*string)) = ""
	*(dest[2].(*string)) = "proj-1"
	*(dest[3].(*string)) = ""
	*(dest[4].(*string)) = "Project One"
	return nil
}

// oneWorkItemScopedRow is oneWorkItemRow's item behind its storage address
// and its version, as the items read of the scope returns it.
type oneWorkItemScopedRow struct {
	oneWorkItemRow
}

func (rows *oneWorkItemScopedRow) Scan(dest ...any) error {
	if len(dest) != 16 {
		return errors.New("unexpected work item scope item column count")
	}
	*(dest[0].(*uuid.UUID)) = workItemFamilyTestRepoID
	*(dest[1].(*time.Time)) = time.Date(2026, 9, 3, 15, 0, 0, 0, time.UTC)
	return rows.oneWorkItemRow.Scan(dest[2:]...)
}

// oneWorkItemCopyRow is oneWorkItemRow's item as the current-copy read returns it.
type oneWorkItemCopyRow struct {
	oneWorkItemRow
}

func (rows *oneWorkItemCopyRow) Scan(dest ...any) error {
	if len(dest) != 10 {
		return errors.New("unexpected work item copy column count")
	}
	completedAt := time.Date(2026, 9, 3, 14, 0, 0, 0, time.UTC)
	*(dest[0].(*uuid.UUID)) = workItemFamilyTestRepoID
	*(dest[1].(*time.Time)) = time.Date(2026, 9, 3, 15, 0, 0, 0, time.UTC)
	*(dest[2].(*string)) = "github"
	*(dest[3].(*string)) = "wi-1"
	*(dest[4].(*string)) = "done"
	*(dest[5].(**time.Time)) = &completedAt
	*(dest[6].(*string)) = ""
	*(dest[7].(*string)) = "proj-1"
	*(dest[8].(*string)) = ""
	*(dest[9].(*string)) = "Project One"
	return nil
}

func (conn *workItemSendFailingConn) PrepareBatch(_ context.Context, query string, _ ...chdriver.PrepareBatchOption) (chdriver.Batch, error) {
	table := "unknown"
	for _, candidate := range []string{
		"work_item_metrics_daily", "work_item_user_metrics_daily", "work_item_cycle_times",
		"estimate_coverage_metrics_daily", "work_item_state_durations_daily", "work_item_blocked_durations_daily",
	} {
		if strings.Contains(query, candidate) {
			table = candidate
			break
		}
	}
	conn.targets = append(conn.targets, table)
	return &workItemSendFailingBatch{fail: table == conn.failTable}, nil
}

type workItemSendFailingBatch struct {
	fail     bool
	appended int
	sent     bool
}

func (batch *workItemSendFailingBatch) Append(...any) error { batch.appended++; return nil }
func (batch *workItemSendFailingBatch) Send() error {
	if batch.fail {
		return errors.New("simulated ambiguous ClickHouse Send() failure")
	}
	batch.sent = true
	return nil
}
func (batch *workItemSendFailingBatch) Abort() error                    { return nil }
func (batch *workItemSendFailingBatch) AppendStruct(any) error          { return errors.New("unused") }
func (batch *workItemSendFailingBatch) Column(int) chdriver.BatchColumn { return nil }
func (batch *workItemSendFailingBatch) Flush() error                    { return nil }
func (batch *workItemSendFailingBatch) IsSent() bool                    { return batch.sent }
func (batch *workItemSendFailingBatch) Rows() int                       { return batch.appended }
func (batch *workItemSendFailingBatch) Columns() []column.Interface     { return nil }
func (batch *workItemSendFailingBatch) Close() error                    { return nil }

var workItemFamilyTestRepoID = uuid.MustParse("44444444-4444-4444-4444-444444444444")

func TestWorkItemComputeFamilyReportsTheFailingWritesOwnCountOnSendAmbiguity(t *testing.T) {
	conn := &workItemSendFailingConn{failTable: "work_item_cycle_times"}
	executor := &WorkItemExecutor{conn: conn, nowUTC: func() time.Time { return time.Unix(0, 0).UTC() }}
	run := Run{OrganizationID: "org-42", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "p1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}

	written, err := executor.ComputeFamily(context.Background(), run, partition)
	if err == nil {
		t.Fatal("ComputeFamily err = nil, want the forced work_item_cycle_times Send() failure to surface")
	}
	// work_item_metrics_daily (1 row) + work_item_user_metrics_daily (1 row,
	// one assignee) both land (total=2 after them), then
	// work_item_cycle_times' own Send() ambiguity must ALSO contribute its
	// own attempted row (1 completed item = 1 CycleTimeRecord) rather than
	// being discarded as 0 -- exact equality, not a loose lower bound: a
	// weak `>= 2` assertion does NOT discriminate the bug this test exists
	// to catch, since the OLD (broken) code also returns exactly 2 here
	// (the two prior writes' total, with cycle_times' own count silently
	// dropped) -- verified this exact assertion goes red on the mutant.
	if written != 3 {
		t.Fatalf("written=%d, want 3 (2 prior rows + 1 from this failing write's own count) -- "+
			"got a value matching what the OLD (broken) code would report, meaning the fix did "+
			"not take effect", written)
	}
	if len(conn.targets) != 3 || conn.targets[2] != "work_item_cycle_times" {
		t.Fatalf("write targets=%v, want exactly 3 ending with work_item_cycle_times", conn.targets)
	}
}

func TestWorkItemEstimateComputeFamilyReportsTheFailingWritesOwnCountOnSendAmbiguity(t *testing.T) {
	conn := &workItemSendFailingConn{failTable: "estimate_coverage_metrics_daily"}
	executor := &WorkItemEstimateExecutor{conn: conn, nowUTC: func() time.Time { return time.Unix(0, 0).UTC() }}
	run := Run{OrganizationID: "org-42", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "p1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}

	written, err := executor.ComputeFamily(context.Background(), run, partition)
	if err == nil {
		t.Fatal("ComputeFamily err = nil, want the forced estimate_coverage_metrics_daily Send() failure to surface")
	}
	if written != 1 {
		t.Fatalf("written=%d, want 1 -- the ONE row this ambiguous Send() failure may have already "+
			"landed (this is the ONLY write in this executor's loop, so `total` before this write "+
			"is always 0 -- reporting 0 here is exactly the bug this pass exists to catch)", written)
	}
}

func TestWorkItemStateComputeFamilyReportsTheFailingWritesOwnCountOnSendAmbiguity(t *testing.T) {
	conn := &workItemSendFailingConn{failTable: "work_item_state_durations_daily"}
	executor := &WorkItemStateExecutor{conn: conn, nowUTC: func() time.Time { return time.Unix(0, 0).UTC() }}
	run := Run{OrganizationID: "org-42", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "p1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}

	written, err := executor.ComputeFamily(context.Background(), run, partition)
	if err == nil {
		t.Fatal("ComputeFamily err = nil, want the forced work_item_state_durations_daily Send() failure to surface")
	}
	// The fixture's one transition (""->"in_progress" at 10:00, between the
	// item's 08:00 created_at and 14:00 completed_at) splits into TWO status
	// segments -- one row per segment -- so this ambiguous Send() failure's
	// own true count is 2, not 1. Verified against the real
	// segmentWorkItemStatuses output, not assumed.
	if written != 2 {
		t.Fatalf("written=%d, want 2 -- the two segment rows this ambiguous Send() failure may have "+
			"already landed (this is the ONLY write in this executor's loop) -- reporting 0 here is "+
			"exactly the bug this pass exists to catch", written)
	}
}

// The per-item blocked snapshot is the second state write. It carries a
// separate durable list/count source, so an ambiguous acknowledgement must
// report the aggregate state rows that landed before it and this writer's own
// attempted snapshot row.
func TestWorkItemStateComputeFamilyReportsBlockedItemWritesOwnCountOnSendAmbiguity(t *testing.T) {
	conn := &workItemSendFailingConn{failTable: "work_item_blocked_durations_daily"}
	executor := &WorkItemStateExecutor{conn: conn, nowUTC: func() time.Time { return time.Unix(0, 0).UTC() }}
	run := Run{OrganizationID: "org-42", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "p1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}

	written, err := executor.ComputeFamily(context.Background(), run, partition)
	if err == nil {
		t.Fatal("ComputeFamily err = nil, want the forced work_item_blocked_durations_daily Send() failure to surface")
	}
	if written != 3 {
		t.Fatalf("written=%d, want 3 (two aggregate state rows plus one blocked-item snapshot that may have landed)", written)
	}
	if len(conn.targets) != 2 || conn.targets[0] != "work_item_state_durations_daily" || conn.targets[1] != "work_item_blocked_durations_daily" {
		t.Fatalf("write targets=%v, want state aggregate then per-item blocked snapshot", conn.targets)
	}
}

// A read that fails must fail the family before any insert: a row computed
// from a part of a work scope would read as a complete answer.
func TestWorkItemScopeFamiliesWriteNothingWhenAReadFails(t *testing.T) {
	run := Run{OrganizationID: "org-1", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "partition-1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}
	reads := map[string]string{
		"the scopes of the partition": "SELECT DISTINCT provider",
		"the items of the scopes":     "SELECT repo_id, last_synced,",
		"the org winner rows":         workItemOrgWinnerReadSQL,
		"the transitions":             "FROM work_item_transitions",
		"the attributions":            "FROM work_item_team_attributions FINAL",
		"the blocked spans":           "FROM work_item_dependencies FINAL",
	}
	families := map[string]func(*workItemSendFailingConn) NativeFamilyExecutor{
		"work_item": func(conn *workItemSendFailingConn) NativeFamilyExecutor {
			return &WorkItemExecutor{conn: conn, nowUTC: time.Now}
		},
		"work_item_estimate": func(conn *workItemSendFailingConn) NativeFamilyExecutor {
			return &WorkItemEstimateExecutor{conn: conn, nowUTC: time.Now}
		},
		"work_item_state": func(conn *workItemSendFailingConn) NativeFamilyExecutor {
			return &WorkItemStateExecutor{conn: conn, nowUTC: time.Now}
		},
	}
	for family, build := range families {
		for name, text := range reads {
			if family == "work_item_estimate" && name == "the transitions" {
				continue // the family reads no transition
			}
			if family != "work_item_state" && name == "the blocked spans" {
				continue // only the state family reads the blocked spans
			}
			t.Run(family+"/"+name, func(t *testing.T) {
				conn := &workItemSendFailingConn{failQuery: text}
				written, err := build(conn).ComputeFamily(context.Background(), run, partition)
				if !errors.Is(err, errWorkItemSimulatedRead) {
					t.Fatalf("error = %v, want the failed read (queries: %d)", err, len(conn.queries))
				}
				if written != 0 || len(conn.targets) != 0 {
					t.Fatalf("written=%d, inserts prepared=%v; want no insert after a failed read", written, conn.targets)
				}
			})
		}
	}
}

// The row version of a family is taken before its first read: a version taken
// after a read could be newer than the version of a run that read newer rows.
func TestWorkItemScopeFamiliesTakeTheVersionBeforeTheFirstRead(t *testing.T) {
	run := Run{OrganizationID: "org-1", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "partition-1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}
	for family, build := range map[string]func(*workItemSendFailingConn, func() time.Time) NativeFamilyExecutor{
		"work_item": func(conn *workItemSendFailingConn, now func() time.Time) NativeFamilyExecutor {
			return &WorkItemExecutor{conn: conn, nowUTC: now}
		},
		"work_item_estimate": func(conn *workItemSendFailingConn, now func() time.Time) NativeFamilyExecutor {
			return &WorkItemEstimateExecutor{conn: conn, nowUTC: now}
		},
		"work_item_state": func(conn *workItemSendFailingConn, now func() time.Time) NativeFamilyExecutor {
			return &WorkItemStateExecutor{conn: conn, nowUTC: now}
		},
	} {
		t.Run(family, func(t *testing.T) {
			conn := &workItemSendFailingConn{}
			queriesAtVersion := []int{}
			now := func() time.Time {
				queriesAtVersion = append(queriesAtVersion, len(conn.queries))
				return time.Now().UTC()
			}
			if _, err := build(conn, now).ComputeFamily(context.Background(), run, partition); err != nil {
				t.Fatal(err)
			}
			if len(conn.queries) == 0 {
				t.Fatal("the family ran no query: the check below would prove nothing")
			}
			if len(queriesAtVersion) != 1 || queriesAtVersion[0] != 0 {
				t.Fatalf("queries that ran before each read of the clock = %v; want one read of the clock, before the first of %d queries",
					queriesAtVersion, len(conn.queries))
			}
		})
	}
}

// The estimate family computes from the items only, so it reads no
// transition; the other two families read them.
func TestWorkItemEstimateFamilyReadsNoTransitions(t *testing.T) {
	run := Run{OrganizationID: "org-1", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "partition-1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}
	for family, test := range map[string]struct {
		build func(*workItemSendFailingConn) NativeFamilyExecutor
		reads int
	}{
		"work_item": {func(conn *workItemSendFailingConn) NativeFamilyExecutor {
			return &WorkItemExecutor{conn: conn, nowUTC: time.Now}
		}, 1},
		"work_item_estimate": {func(conn *workItemSendFailingConn) NativeFamilyExecutor {
			return &WorkItemEstimateExecutor{conn: conn, nowUTC: time.Now}
		}, 0},
		"work_item_state": {func(conn *workItemSendFailingConn) NativeFamilyExecutor {
			return &WorkItemStateExecutor{conn: conn, nowUTC: time.Now}
		}, 1},
	} {
		t.Run(family, func(t *testing.T) {
			conn := &workItemSendFailingConn{}
			if _, err := test.build(conn).ComputeFamily(context.Background(), run, partition); err != nil {
				t.Fatal(err)
			}
			reads := 0
			for _, query := range conn.queries {
				if strings.Contains(query, "FROM work_item_transitions") {
					reads++
				}
			}
			if reads != test.reads {
				t.Errorf("reads of work_item_transitions = %d, want %d (queries: %d)", reads, test.reads, len(conn.queries))
			}
		})
	}
}

// A Send() that fails may have landed its rows. Each write of the three
// families that write once for a partition must then return the error as
// ErrPartialWrite with the count of the rows that may be stored: the
// dispatcher reads every other error as a refusal with no row.
func TestWorkItemScopeFamiliesClassifyAFailedSendAsPartialWrite(t *testing.T) {
	run := Run{OrganizationID: "org-42", TargetDay: time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)}
	partition := Partition{ID: "p1", RepoIDs: []RepositoryID{RepositoryID(workItemFamilyTestRepoID.String())}}
	now := func() time.Time { return time.Unix(0, 0).UTC() }
	workItem := func(conn *workItemSendFailingConn) NativeFamilyExecutor {
		return &WorkItemExecutor{conn: conn, nowUTC: now}
	}
	estimate := func(conn *workItemSendFailingConn) NativeFamilyExecutor {
		return &WorkItemEstimateExecutor{conn: conn, nowUTC: now}
	}
	state := func(conn *workItemSendFailingConn) NativeFamilyExecutor {
		return &WorkItemStateExecutor{conn: conn, nowUTC: now}
	}
	for _, test := range []struct {
		family  string
		table   string
		build   func(*workItemSendFailingConn) NativeFamilyExecutor
		written int
	}{
		{"work_item", "work_item_metrics_daily", workItem, 1},
		{"work_item", "work_item_user_metrics_daily", workItem, 2},
		{"work_item", "work_item_cycle_times", workItem, 3},
		{"work_item_estimate", "estimate_coverage_metrics_daily", estimate, 1},
		{"work_item_state", "work_item_state_durations_daily", state, 2},
		{"work_item_state", "work_item_blocked_durations_daily", state, 3},
	} {
		t.Run(test.family+"/"+test.table, func(t *testing.T) {
			conn := &workItemSendFailingConn{failTable: test.table}
			written, err := test.build(conn).ComputeFamily(context.Background(), run, partition)
			if len(conn.targets) == 0 || conn.targets[len(conn.targets)-1] != test.table {
				t.Fatalf("write targets = %v; want the last insert to be %s, the one whose Send() fails", conn.targets, test.table)
			}
			if !errors.Is(err, ErrPartialWrite) {
				t.Fatalf("written = %d, err = %v; want ErrPartialWrite: the failed Send() may have landed rows", written, err)
			}
			if !strings.Contains(err.Error(), "simulated ambiguous ClickHouse Send() failure") {
				t.Fatalf("err = %v; want the cause of the failed Send() kept in the chain", err)
			}
			if written != test.written {
				t.Fatalf("written = %d, want %d (the rows of the earlier writes and of the failed one)", written, test.written)
			}
		})
	}
}
