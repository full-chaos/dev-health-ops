package daily

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/chtime"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/querybound"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
	"github.com/full-chaos/dev-health-ops/internal/teamkeytables"
)

// workItemStateWorkItem is the narrow subset of the `work_items` ClickHouse
// table (internal/chmigrate/history/009_raw_work_items.sql +
// 050_work_items_native_team_key_project_name.sql) that
// compute_work_item_state_durations_daily reads. Field names mirror
// WorkItem (src/dev_health_ops/models/work_items.py) so callers porting the
// Python logic can match fields 1:1.
type workItemStateWorkItem struct {
	WorkItemID    string
	Provider      string
	Status        string // already-normalized WorkItemStatusCategory string
	ProjectKey    string
	ProjectID     string
	NativeTeamKey string
	ProjectName   string
	CreatedAt     time.Time
	CompletedAt   *time.Time
	// attributionScope is the work scope the item's attribution is keyed by
	// (workitemmetrics.AttributionKey): set in the scope set, empty in the org
	// set.
	attributionScope string
}

// workScopeID ports WorkItem.work_scope_id
// (src/dev_health_ops/models/work_items.py:88-119) byte-for-byte: jira uses
// project_key when present; every other provider prefers project_id, then
// project_name, then native_team_key (a team-only Linear issue keeps a
// non-empty scope key), then falls back to project_key too (covers a
// non-jira item whose project_key is set but the three fields above are
// all empty). May return "".
func (item workItemStateWorkItem) workScopeID() string {
	return workitemmetrics.WorkScopeID(item.Provider, item.ProjectKey, item.ProjectID, item.NativeTeamKey, item.ProjectName)
}

// workItemStateTransition is the narrow subset of `work_item_transitions`
// (same migration) compute_work_item_state_durations_daily reads.
type workItemStateTransition struct {
	WorkItemID string
	OccurredAt time.Time
	FromStatus string // "" is a valid, meaningful value -- see _segment_statuses
	ToStatus   string
}

// LoadWorkItemStateWorkItems ports the item half of ClickHouseMetricsLoader.
// load_work_items (src/dev_health_ops/metrics/loaders/clickhouse.py:454) --
// SAME predicate, scoped to one partition's (org, repo, day-window): a work
// item is included when it was created before the window ends AND it is
// either not-yet-done or completed no earlier than the window's start (so a
// long-lived open item and an item completed inside this window are both
// read; an item that finished before the window started is excluded, exactly
// like the Python filter). `work_items` is ReplacingMergeTree(last_synced)
// keyed on (repo_id, work_item_id) -- FINAL is a complete, correct dedup here
// (WORK_ITEMS_DEDUPED = "work_items FINAL",
// sinks/clickhouse/idempotency.py:5), unlike the transitions table below.
func LoadWorkItemStateWorkItems(
	ctx context.Context, conn repositoryRows, organizationID string, repoID uuid.UUID, start, end time.Time,
) ([]workItemStateWorkItem, error) {
	if conn == nil || strings.TrimSpace(organizationID) == "" || !start.Before(end) {
		return nil, ErrInvalidState
	}
	rows, err := conn.Query(ctx, `
SELECT work_item_id, provider, status, project_key, project_id, native_team_key, project_name, created_at, completed_at
FROM work_items FINAL
WHERE org_id = ? AND repo_id = ?
  AND created_at < ?
  AND (status != 'done' OR completed_at >= ?)`,
		organizationID, repoID.String(), end.UTC(), start.UTC(),
	)
	if err != nil {
		return nil, fmt.Errorf("load work_item_state work items: %w", err)
	}
	defer rows.Close()

	var items []workItemStateWorkItem
	for rows.Next() {
		var (
			item        workItemStateWorkItem
			completedAt *time.Time
		)
		if err := rows.Scan(
			&item.WorkItemID, &item.Provider, &item.Status, &item.ProjectKey, &item.ProjectID,
			&item.NativeTeamKey, &item.ProjectName, &item.CreatedAt, &completedAt,
		); err != nil {
			return nil, fmt.Errorf("scan work_item_state work item: %w", err)
		}
		item.CompletedAt = completedAt
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate work_item_state work items: %w", err)
	}
	return items, nil
}

// LoadWorkItemStateTransitions reads the transitions of ONE repository's work
// items, selected by the work item ids of that repository's stored items.
//
// # Why by work item id, and not by repo_id
//
// work_item_transitions has a repo_id column, and this loader used to filter on
// it. The sync routes write transition rows with NO repository id (the row
// type has no such field: internal/providersync/github_work_items_rows.go,
// githubWorkItemTransitionRow), so the column holds the nil UUID for every
// provider. For a repository-scoped provider (GitHub, GitLab) the filter
// `repo_id = <the repository>` therefore matched nothing: the work_item_state
// family skipped the repository and wrote no rows, and the work_item family
// computed its cycle and started numbers from zero transitions. A transition
// belongs to its work item, and the work item names its repository, so the
// items are the relation of record. The `provider` column is not used either:
// the sink never fills it.
//
// # Dedup contract
//
// `work_item_transitions` is ReplacingMergeTree(last_synced) ORDER BY
// (org_id, repo_id, work_item_id, occurred_at, tie_ordinal) (migration 170).
// The writers give every transition of one item at one instant its own
// tie_ordinal (a timeline event its content rank, a Projects v2 board event
// its board's slot), so a merge keeps each of them; the statuses, raw values
// and actor are not in the key, so a re-sync of one event replaces its row.
// This query GROUPs BY every semantic column of the event (org_id,
// work_item_id, occurred_at, from_status, to_status, from_status_raw,
// to_status_raw, actor) -- collapsing only re-synced COPIES of the identical
// event (including two parts not merged yet), never two distinct same-instant
// transitions. The order inside an instant comes from the status chain
// (workitemmetrics.OrderTransitions), not from tie_ordinal. tie_ordinal is read
// only to drop a Projects v2 board row stored before 170 whose board now writes
// the same event at its slot with another status (workitemmetrics.StaleBoardTieZeroSQL).
// repo_id and provider are NOT part of the identity: neither is filled by the
// sync sink, and a copy of one event that differs only in one of them is still
// the same event.
func LoadWorkItemStateTransitions(
	ctx context.Context, conn repositoryRows, organizationID string, repoID uuid.UUID, end time.Time,
) ([]workItemStateTransition, error) {
	if conn == nil || strings.TrimSpace(organizationID) == "" {
		return nil, ErrInvalidState
	}
	rows, err := conn.Query(ctx, `
SELECT work_item_id, occurred_at, from_status, to_status
FROM (
	SELECT
		org_id, work_item_id, occurred_at,
		from_status, to_status, from_status_raw, to_status_raw, actor,
		max(last_synced) AS last_synced
	FROM (
		SELECT `+workitemmetrics.StoredTransitionColumnsSQL+`
		FROM work_item_transitions
		WHERE org_id = ? AND occurred_at < fromUnixTimestamp64Micro(?, 'UTC')
		  AND work_item_id IN (
			SELECT work_item_id FROM work_items WHERE org_id = ? AND repo_id = ?)
	)
	WHERE NOT `+workitemmetrics.StaleBoardTieZeroSQL+`
	GROUP BY org_id, work_item_id, occurred_at,
		from_status, to_status, from_status_raw, to_status_raw, actor
)`,
		organizationID, chtime.Micros(end), organizationID, repoID.String(),
	)
	if err != nil {
		return nil, fmt.Errorf("load work_item_state transitions: %w", err)
	}
	defer rows.Close()

	var transitions []workItemStateTransition
	for rows.Next() {
		var transition workItemStateTransition
		if err := rows.Scan(&transition.WorkItemID, &transition.OccurredAt, &transition.FromStatus, &transition.ToStatus); err != nil {
			return nil, fmt.Errorf("scan work_item_state transition: %w", err)
		}
		transitions = append(transitions, transition)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate work_item_state transitions: %w", err)
	}
	return transitions, nil
}

// workItemPrimaryAttribution is one work item's winning
// (is_primary=1) row from `work_item_team_attributions`.
type workItemPrimaryAttribution struct {
	TeamID   string // "" when the primary row's team_id is NULL (e.g. source=unassigned)
	TeamName string
	// CoOwnerTeamIDs are the item's other teams (is_primary = 2), read only by
	// the work_item family for the team split of a person's row.
	CoOwnerTeamIDs []string
}

// LoadWorkItemPrimaryTeamAttributions reads the primary (is_primary=1) row
// per work item from `work_item_team_attributions` for one repo, INSTEAD OF
// recomputing the 9-source resolve_team_attribution cascade
// (compute_work_items.py:507) in Go.
//
// # Why a read, not a recompute (CHAOS-4278)
//
// Team attribution is sync-derived by rule -- the admin override is the
// only exception (docs/contribute/architecture/team-attribution.md §0) --
// and `work_item_team_attributions` is already the materialized output of
// that exact cascade, written every partition by
// compute_work_item_team_attributions (compute_work_items.py:1498), which
// is called from job_daily.py:1559 with the SAME team_resolver /
// project_key_resolver / linked_issue_resolver / attribution_context this
// family's own team resolution (compute_work_item_state_durations.py's
// `_resolve_team`) would otherwise need. Recomputing the cascade a second
// time in Go would duplicate ~1000 lines of admin-override/provider-layer/
// linked-issue-donor-walk logic with no independent value: both computations
// read the identical inputs and would either agree (redundant) or disagree
// (a bug in the duplicate, not evidence of anything). Reading the row
// instead makes `work_item_team_attributions` the single source of truth,
// matching how the Go read side already consumes it elsewhere
// (`build_unit_team_subquery`).
//
// Measured equivalence (local, org 70d529e0, 2026-09-01, one harness, both
// FINAL): work_item_cycle_times.team_id (written by the SAME
// resolve_team_attribution call, same job run, same normalize_team_id/
// normalize_team_name wrapper compute_work_item_state_durations.py's own
// _resolve_team applies) vs this table's is_primary=1 row --
// 528/528 match over the trailing 14 days, 1903/1903 over 90 days, 0
// mismatches, 0 missing. See CHAOS-4278 Linear comment (2026-09-01) for the
// full breakdown and its coverage caveat: this org's real data only ever
// resolves via 2 of the cascade's 9 sources (native_team, issue_project);
// the other 7 are equivalent by construction (identical function, identical
// run) but not independently measured.
//
// `work_item_team_attributions` is ReplacingMergeTree(computed_at) ORDER BY
// (org_id, repo_id, work_item_id, ifNull(team_id,”), source) -- FINAL alone
// does not collapse to one row per work item (the key includes team_id and
// source, so a losing candidate and the winning one are DIFFERENT keys and
// both survive FINAL). Codex round-1 P1 finding (CHAOS-4278, 2026-09-01),
// verified by reading the canonical Python readers of this exact table
// (job_work_items.py:295-301 `_load_prior_primary_attributions`,
// native_status_change.py:107-116): a plain `is_primary = 1` filter is NOT
// enough either -- `compute_work_item_team_attributions` appends every
// candidate of one compute run and never deletes prior ones, so an OLDER
// run's is_primary=1 candidate (a different team_id, hence a different
// ORDER BY key) survives FINAL as a stale EXTRA is_primary row alongside the
// current run's. Every documented reader of this table therefore adds the
// SAME `(work_item_id, computed_at) IN (SELECT work_item_id, max(computed_at)
// ... GROUP BY work_item_id)` latest-snapshot fence on top of `is_primary=1`
// -- this query now does too, verbatim, rather than a narrower Go-specific
// re-derivation. Without it, LoadWorkItemPrimaryTeamAttributions's map
// build (which last-write-wins on ClickHouse's returned row order for a
// given work_item_id) could pick either the current or a stale candidate
// nondeterministically.
//
// A work item with no matching row here (not yet attributed this run, or
// never synced) is simply absent from the returned map -- the caller
// applies the same normalize_team_id/normalize_team_name defaults
// ("unassigned"/"Unassigned") Python applies to a nil resolver result.
//
// KNOWN REMAINING GAP (codex round-1 P1, not yet resolved -- see
// WorkItemStateExecutor's doc comment and CHAOS-4278's handoff): this fence
// guarantees "the latest snapshot THIS QUERY CAN SEE", not "today's
// snapshot". `internal/workerservice/daily.go`'s PartitionHandler.Work runs
// every registered NativeFamilyExecutor (this one included) BEFORE the
// Python compatibility bridge call that recomputes `work_item_attribution`
// for the SAME partition (daily.go: computeNativeFamilies then
// compatibility.ComputePartition) -- so for an item whose attribution is
// new or has changed since the LAST successful `work_item_attribution` run,
// this family reads a stale (or, for a brand-new item, ABSENT) snapshot,
// not the one Python is about to compute moments later for this same day.
func LoadWorkItemPrimaryTeamAttributions(
	ctx context.Context, conn repositoryRows, organizationID string, repoID uuid.UUID,
) (map[string]workItemPrimaryAttribution, error) {
	if conn == nil || strings.TrimSpace(organizationID) == "" {
		return nil, ErrInvalidState
	}
	rows, err := conn.Query(ctx, `
SELECT work_item_id, ifNull(team_id, ''), ifNull(team_name, '')
FROM work_item_team_attributions FINAL
WHERE org_id = ? AND repo_id = ? AND is_primary = 1
  AND (work_item_id, computed_at) IN (
      SELECT work_item_id, max(computed_at)
      FROM work_item_team_attributions
      WHERE org_id = ? AND repo_id = ?
      GROUP BY work_item_id)`,
		organizationID, repoID.String(), organizationID, repoID.String(),
	)
	if err != nil {
		return nil, fmt.Errorf("load work_item_state primary attributions: %w", err)
	}
	defer rows.Close()

	attributions := make(map[string]workItemPrimaryAttribution)
	for rows.Next() {
		var (
			workItemID string
			attr       workItemPrimaryAttribution
		)
		if err := rows.Scan(&workItemID, &attr.TeamID, &attr.TeamName); err != nil {
			return nil, fmt.Errorf("scan work_item_state primary attribution: %w", err)
		}
		attributions[workItemID] = attr
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate work_item_state primary attributions: %w", err)
	}
	return attributions, nil
}

// workItemStateDailyRow is one aggregated output row, matching
// WorkItemStateDurationDailyRecord (schemas.py:598-609).
type workItemStateDailyRow struct {
	Provider      string
	WorkScopeID   string
	TeamID        string
	TeamName      string
	Status        string
	DurationHours float64
	ItemsTouched  uint32
	AvgWIP        float64
}

// workItemBlockedDurationDailyRow is one item's daily blocked-duration
// snapshot. Every item the daily state worker processes that contributes state
// time to the day has a row, including a zero duration. The zero replaces a
// prior blocked result when a recompute finds no blocked interval for that
// item.
type workItemBlockedDurationDailyRow struct {
	Provider      string
	WorkScopeID   string
	TeamID        string
	TeamName      string
	WorkItemID    string
	DurationHours float64
}

// workItemStateBatchConn is the narrow write capability
// WriteWorkItemStateDurationsDaily needs.
type workItemStateBatchConn interface {
	PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error)
}

// WriteWorkItemStateDurationsDaily ports the write side of
// write_work_item_state_durations (sinks/clickhouse/work_graph.py:312) --
// same table, same column list/order. `work_item_state_durations_daily` is a
// plain MergeTree (no ReplacingMergeTree/dedup key), matching Python's
// existing insert-only, no-idempotency contract for this table exactly: a
// partition recompute duplicates rows here today (in both languages) rather
// than replacing them, which is out of this port's scope to fix. The views
// (org, scope and team rows) and the count are those of
// WriteWorkItemMetricsDaily.
func WriteWorkItemStateDurationsDaily(
	ctx context.Context, conn workItemStateBatchConn, organizationID string, day time.Time,
	orgRows, scopeRows, teamRows []workItemStateDailyRow, computedAt time.Time,
) (int, error) {
	if len(orgRows) == 0 && len(scopeRows) == 0 && len(teamRows) == 0 {
		return 0, nil
	}
	if conn == nil || strings.TrimSpace(organizationID) == "" {
		return 0, ErrInvalidState
	}
	dayValue := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	computedAtUTC := computedAt.UTC()
	viewRows, keys, firsts := workItemViews(orgRows, scopeRows, teamRows, nil, stateDurationsDailyKey)
	legacy, err := legacyRetractionVersions(ctx, conn, teamkeytables.WorkItemStateDurationsDaily, organizationID, dayValue, keys, computedAtUTC)
	if err != nil {
		return 0, err
	}
	batch, err := conn.PrepareBatch(ctx, `INSERT INTO work_item_state_durations_daily (
		day, provider, work_scope_id, team_id, team_name, status,
		duration_hours, items_touched, avg_wip, computed_at, org_id, row_view)`)
	if err != nil {
		return 0, fmt.Errorf("prepare work_item_state_durations_daily batch: %w", err)
	}
	defer batch.Abort()
	type entry struct {
		row  workItemStateDailyRow
		view string
		at   time.Time
	}
	entries := make([]entry, 0, len(viewRows)+len(keys))
	for _, viewRow := range viewRows {
		entries = append(entries, entry{viewRow.row, viewRow.view, computedAtUTC})
	}
	zeroRows := 0
	for index, row := range firsts {
		if retraction, retracted := legacy[keys[index].text()]; retracted {
			zero := workItemStateDailyRow{
				Provider: row.Provider, WorkScopeID: row.WorkScopeID, TeamID: row.TeamID, TeamName: row.TeamName, Status: row.Status,
			}
			entries = append(entries, entry{zero, teamkeytables.LegacyRowView, retraction.version})
			zeroRows++
		}
	}
	for _, item := range entries {
		row := item.row
		if err := batch.Append(
			dayValue, row.Provider, row.WorkScopeID, row.TeamID, row.TeamName, row.Status,
			row.DurationHours, row.ItemsTouched, row.AvgWIP, item.at, organizationID, item.view,
		); err != nil {
			return 0, fmt.Errorf("append work_item_state_durations_daily row: %w", err)
		}
	}
	// CHAOS-5190 confirmation-pass sweep: Send is the one call here that
	// crosses the network, so a Send error is AMBIGUOUS -- ClickHouse may
	// have committed the insert server-side and only the acknowledgement
	// was lost. Report the true row count on this specific error path
	// (never on PrepareBatch/Append, which have not crossed the network
	// and genuinely wrote nothing), so the caller fails CLOSED on the
	// ambiguity instead of silently open (matches
	// work_graph_edges_native_clickhouse.go's established pattern).
	if err := batch.Send(); err != nil {
		return len(keys) + zeroRows, fmt.Errorf("send work_item_state_durations_daily batch: %w", err)
	}
	return len(keys) + zeroRows, nil
}

// stateDurationsDailyKey is the key of a row of work_item_state_durations_daily
// without row_view.
func stateDurationsDailyKey(row workItemStateDailyRow) staleKey {
	return staleKey{row.Provider, row.WorkScopeID, row.TeamID, row.Status}
}

// WriteWorkItemBlockedDurationsDaily writes the per-item source for the
// Blocked Work evidence list. The migration defines a
// ReplacingMergeTree(computed_at) keyed by the item's stable day identity, so
// a positive duration and a later zero are two versions of one daily snapshot.
// Scope and team remain snapshot fields: including either in the key would
// keep a stale positive result if the item's attribution changes.
func WriteWorkItemBlockedDurationsDaily(
	ctx context.Context, conn workItemStateBatchConn, organizationID string, day time.Time,
	rows []workItemBlockedDurationDailyRow, computedAt time.Time,
) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if conn == nil || strings.TrimSpace(organizationID) == "" {
		return 0, ErrInvalidState
	}
	batch, err := conn.PrepareBatch(ctx, `INSERT INTO work_item_blocked_durations_daily (
		day, provider, work_scope_id, team_id, team_name, work_item_id,
		duration_hours, computed_at, org_id)`)
	if err != nil {
		return 0, fmt.Errorf("prepare work_item_blocked_durations_daily batch: %w", err)
	}
	dayValue := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	computedAtUTC := computedAt.UTC()
	for _, row := range rows {
		if err := batch.Append(
			dayValue, row.Provider, row.WorkScopeID, row.TeamID, row.TeamName, row.WorkItemID,
			row.DurationHours, computedAtUTC, organizationID,
		); err != nil {
			return 0, fmt.Errorf("append work_item_blocked_durations_daily row: %w", err)
		}
	}
	if err := batch.Send(); err != nil {
		return len(rows), fmt.Errorf("send work_item_blocked_durations_daily batch: %w", err)
	}
	return len(rows), nil
}

// liveBlockedSnapshotsOfItemsSQL reads, for the listed items of one day, the newest blocked snapshot of each
// (provider, item) whose duration is above 0. Its arguments are the organization, the day and the ids.
const liveBlockedSnapshotsOfItemsSQL = `
SELECT provider, work_item_id,
       argMax(work_scope_id, computed_at), argMax(team_id, computed_at), argMax(team_name, computed_at),
       max(computed_at)
FROM work_item_blocked_durations_daily
WHERE org_id = ? AND day = ? AND work_item_id IN ?
GROUP BY provider, work_item_id
HAVING argMax(duration_hours, computed_at) > 0`

type workItemStateRetractConn interface {
	repositoryRows
	workItemStateBatchConn
}

// retractBlockedSnapshotsOfItemsOffTheDay writes a 0 snapshot over each live positive blocked snapshot of an item
// that is not an item of the day (its current copy does not pass the day; keepCurrentCopiesOfDay). The family writes
// a snapshot only for an item it computes, so without the 0 an earlier compute's positive snapshot stays the newest.
// An item with no live positive snapshot gets no row. Each 0 is newer than the snapshot it supersedes (computedAt, or
// one millisecond after the stored snapshot).
func retractBlockedSnapshotsOfItemsOffTheDay(
	ctx context.Context, conn workItemStateRetractConn, organizationID string, day time.Time,
	offTheDay map[workItemIdentity]struct{}, computedAt time.Time,
) (int, error) {
	if len(offTheDay) == 0 {
		return 0, nil
	}
	ids := make([]string, 0, len(offTheDay))
	seen := make(map[string]struct{}, len(offTheDay))
	for identity := range offTheDay {
		if _, duplicate := seen[identity.workItemID]; !duplicate {
			seen[identity.workItemID] = struct{}{}
			ids = append(ids, identity.workItemID)
		}
	}
	sort.Strings(ids)
	dayValue := workitemmetrics.UTCDay(day)
	type liveSnapshot struct {
		row    workItemBlockedDurationDailyRow
		stored time.Time
	}
	var live []liveSnapshot
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, maxWorkItemScopeFilterBytes) {
		rows, err := conn.Query(ctx, liveBlockedSnapshotsOfItemsSQL, organizationID, dayValue, chunk)
		if err != nil {
			return 0, fmt.Errorf("load live blocked snapshots: %w", err)
		}
		for rows.Next() {
			var snapshot liveSnapshot
			if err := rows.Scan(&snapshot.row.Provider, &snapshot.row.WorkItemID, &snapshot.row.WorkScopeID,
				&snapshot.row.TeamID, &snapshot.row.TeamName, &snapshot.stored); err != nil {
				rows.Close()
				return 0, fmt.Errorf("scan live blocked snapshot: %w", err)
			}
			if _, off := offTheDay[workItemIdentity{snapshot.row.Provider, snapshot.row.WorkItemID}]; off {
				live = append(live, snapshot)
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return 0, fmt.Errorf("iterate live blocked snapshots: %w", err)
		}
	}
	if len(live) == 0 {
		return 0, nil
	}
	batch, err := conn.PrepareBatch(ctx, `INSERT INTO work_item_blocked_durations_daily (
		day, provider, work_scope_id, team_id, team_name, work_item_id,
		duration_hours, computed_at, org_id)`)
	if err != nil {
		return 0, fmt.Errorf("prepare work_item_blocked_durations_daily retraction batch: %w", err)
	}
	for _, snapshot := range live {
		version := computedAt.UTC().Truncate(time.Millisecond)
		if floor := snapshot.stored.UTC().Truncate(time.Millisecond).Add(time.Millisecond); floor.After(version) {
			version = floor
		}
		row := snapshot.row
		if err := batch.Append(
			dayValue, row.Provider, row.WorkScopeID, row.TeamID, row.TeamName, row.WorkItemID, 0.0, version, organizationID,
		); err != nil {
			return 0, fmt.Errorf("append work_item_blocked_durations_daily retraction row: %w", err)
		}
	}
	if err := batch.Send(); err != nil {
		return len(live), fmt.Errorf("send work_item_blocked_durations_daily retraction batch: %w", err)
	}
	return len(live), nil
}
