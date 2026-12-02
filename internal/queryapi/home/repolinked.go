package home

import (
	"context"
	"errors"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/deltarule"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/linktier"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/linkeditems"
)

// CHAOS-9094: the four work-item metrics (cycle_time, throughput,
// wip_saturation, blocked_work) under a repository filter.
//
// Their daily tables hold no item and no repository: a row is a (day, provider,
// work scope, team). A repository scopes them through the ITEMS linked to that
// repository's pull requests, and the one link of record is the table
// work_graph_issue_pr (its provenance tier: native > explicit_text >
// heuristic). Never an issue's own repository column, never an issue-key
// prefix, never a team's repositories.
//
// With a repository filter the metric is computed at request time from the
// linked items by the daily job's own compute (daily.ComputeWorkItemMetricsDay:
// the function the work_item family calls), then aggregated as the Home read
// aggregates the daily table (see aggregateLinkedRows). blocked_work reads the
// per-item rows the work_item_state family stores
// (work_item_blocked_durations_daily). With no repository filter nothing here
// runs and the daily tables serve.

const (
	// repoLinkedMaxExecutionSeconds bounds every request-time statement. A
	// statement past it is a STATED state (repoLinkTimedOut), never an empty
	// tile and never the unfiltered value.
	repoLinkedMaxExecutionSeconds = 8

	// The states MetricDelta.RepoLinkState carries.
	repoLinkLinked   = "linked"
	repoLinkNoLinks  = "no_links"
	repoLinkTimedOut = "timed_out"
	// repoLinkTooLarge: the read returned more rows than the bound
	// (RepoLinkedMaxResultRows): the four metrics have no data, the Home
	// document is served.
	repoLinkTooLarge = "too_large"
)

// RepoLinkedMaxResultRows is the ONE row bound of the repo-linked read, sent as a
// per-statement setting (max_result_rows) so REST (whose client defaults to 1,000
// rows) and GraphQL (500,000) read the same way. A repository's view holds one row
// per linked item (about 11,000 on the largest organization measured); 200,000 is
// far above that and below the GraphQL client's bound. Past it the read says
// "too_large". A variable so a test can lower it.
var RepoLinkedMaxResultRows uint64 = 200_000

// repoLinkedMetrics are the metrics a repository filter scopes through links.
var repoLinkedMetrics = map[string]bool{
	"cycle_time": true, "throughput": true, "wip_saturation": true, "blocked_work": true,
}

// RepoLinkBasis counts the items of a repository's view by the best provenance
// tier of the links that put them there: a lower tier is never counted as
// native.
type RepoLinkBasis struct {
	Native       int `json:"native"`
	ExplicitText int `json:"explicit_text"`
	Heuristic    int `json:"heuristic"`
}

// RepoLinkCoverage says how much of the work the repository view can see: an
// item with no link is in no repository's view.
type RepoLinkCoverage struct {
	LinkedItems   int `json:"linked_items"`
	ItemsInWindow int `json:"items_in_window"`
}

// repoLinkedView is everything one request reads once for the four metrics.
type repoLinkedView struct {
	state string
	// versions are every stored row (copy) of the linked items that have a copy that
	// passes the predicate of some day of the two windows: an item counts on a day
	// only when its current copy passes it (linkeditems.RowsByDay), as the daily job
	// decides it.
	versions       []linkeditems.Version
	attributions   map[linkeditems.Address]workitemmetrics.PrimaryAttribution
	blocked        []blockedItemRow
	basis          RepoLinkBasis
	multiRepoItems int
	coverage       RepoLinkCoverage
	// rowsByDay are the compute's rows for every day of both windows (the team rows
	// for one team).
	rowsByDay map[time.Time][]workitemmetrics.MetricsDailyRow
	// setRows: rowsByDay holds only items the team set owns, under any primary team.
	setRows bool
}

// blockedItemRow is the per-item blocked hours of one (day, team); a team can have two
// rows of a day (its own items and the items it co-owns, readCoOwnedBlocked).
type blockedItemRow struct {
	Day      time.Time
	TeamID   string
	Duration float64 // the hours of the items with blocked hours that day
	Positive int64   // how many items had blocked hours that day
}

// repoLinkedLoader loads the view once for the request, whichever of the four
// metrics asks first.
type repoLinkedLoader struct {
	client                                     QueryClient
	f                                          Filters
	orgID                                      string
	repoIDs                                    []string
	compareStart, compareEnd, startDay, endDay time.Time
	// asOf is the response's own instant: the team ownership is read at it, as the
	// repository-keyed metrics read it.
	asOf time.Time

	once sync.Once
	view *repoLinkedView
	err  error
}

type repoLinkedKey struct{}

func withRepoLinkedLoader(ctx context.Context, loader *repoLinkedLoader) context.Context {
	return context.WithValue(ctx, repoLinkedKey{}, loader)
}

func repoLinkedLoaderFrom(ctx context.Context) *repoLinkedLoader {
	loader, _ := ctx.Value(repoLinkedKey{}).(*repoLinkedLoader)
	return loader
}

// repoLinkedRepoRefs are the repositories the request names.
func repoLinkedRepoRefs(f Filters) []string {
	return teamscope.NamedRepoRefs(f.Scope.Level, f.Scope.IDs, f.What.Repos)
}

func (loader *repoLinkedLoader) load(ctx context.Context) (*repoLinkedView, error) {
	loader.once.Do(func() { loader.view, loader.err = loader.read(ctx) })
	if loader.view == nil && loader.err == nil {
		// The read did not finish (its goroutine was stopped): never an empty view.
		return nil, errors.New("home: the repo-linked read did not finish")
	}
	return loader.view, loader.err
}

func (loader *repoLinkedLoader) read(ctx context.Context) (*repoLinkedView, error) {
	view := &repoLinkedView{state: repoLinkLinked}
	ids, err := resolveRepoIDs(ctx, loader.client, repoLinkedRepoRefs(loader.f), loader.orgID)
	if err != nil {
		// A bound hit while resolving the named repositories degrades the four
		// metrics only, as a bound hit in the linked read does (D5863).
		if reason := repoLinkBoundHit(err); reason != "" {
			slog.Warn("home: repository resolution for the repo-linked read hit a bound",
				"operation", "home.repo_linked_resolve", "org_id", loader.orgID, "state", reason,
				"max_execution_seconds", repoLinkedMaxExecutionSeconds, "error", err)
			return &repoLinkedView{state: reason}, nil
		}
		return nil, err
	}
	// With a team scope the filters AND (D5844, decided with CHAOS-9098): only the named
	// repositories the team HOLDS (team_repo_ownership, the rule the repository-keyed
	// metrics use) are in the view; a repository the team does not hold has no data,
	// whatever item is linked to it and attributed to the team (CHAOS-9191).
	if loader.f.Scope.Level == "team" {
		held, err := teamscope.HeldRepoIDs(ctx, loader.client, loader.orgID, ids, loader.f.Scope.IDs, loader.asOf)
		if err != nil {
			if reason := repoLinkBoundHit(err); reason != "" {
				return &repoLinkedView{state: reason}, nil
			}
			return nil, err
		}
		ids = held
	}
	loader.repoIDs = ids
	if len(ids) == 0 {
		// Named repositories that resolve to nothing, or that the team does not hold: the
		// filter matches nothing.
		view.state = repoLinkNoLinks
		return view, nil
	}
	view, err = loader.readLinked(ctx, view)
	if err != nil {
		// A bound hit in this read degrades the four metrics only, never the whole
		// Home document: a stated state, no data, never the unfiltered value.
		if reason := repoLinkBoundHit(err); reason != "" {
			slog.Warn("home: repository-linked work-item read hit a bound",
				"operation", "home.repo_linked_work_items", "org_id", loader.orgID, "state", reason,
				"max_execution_seconds", repoLinkedMaxExecutionSeconds, "max_result_rows", RepoLinkedMaxResultRows,
				"repositories", len(loader.repoIDs), "error", err)
			return &repoLinkedView{state: reason}, nil
		}
		return nil, err
	}
	return view, nil
}

// repoLinkedTeamSet reports a team set (two ids or more; the ids are a set by then, ResolveScope): its items are the
// ones any team of the set owns a live copy of.
func repoLinkedTeamSet(f Filters) bool {
	return !f.Scope.unresolved && f.Scope.Level == "team" && len(f.Scope.IDs) > 1
}

// repoLinkBoundHit names the state of a read that hit its time bound (ClickHouse
// code 159) or its row bound (code 396), "" for any other error.
func repoLinkBoundHit(err error) string {
	text := strings.ToLower(err.Error())
	switch {
	case strings.Contains(text, "timeout_exceeded") || strings.Contains(text, "code: 159") || errors.Is(err, context.DeadlineExceeded):
		return repoLinkTimedOut
	case strings.Contains(text, "too_many_rows_or_bytes") || strings.Contains(text, "code: 396") || strings.Contains(text, "limit for result exceeded"):
		return repoLinkTooLarge
	}
	return ""
}

const repoLinkedSettings = "\nSETTINGS max_execution_time = %d, max_result_rows = %d"

func (loader *repoLinkedLoader) bindings() []dhclickhouse.Binding {
	return loader.items(fmt.Sprintf(repoLinkedSettings, repoLinkedMaxExecutionSeconds, RepoLinkedMaxResultRows)).Bindings()
}

func (loader *repoLinkedLoader) items(budget string) linkeditems.Loader {
	return linkeditems.Loader{Client: loader.client, OrgID: loader.orgID, RepoIDs: loader.repoIDs,
		WindowStart: loader.compareStart, WindowEnd: loader.endDay, Budget: budget}
}

func (loader *repoLinkedLoader) readLinked(ctx context.Context, view *repoLinkedView) (*repoLinkedView, error) {
	budget := fmt.Sprintf(repoLinkedSettings, repoLinkedMaxExecutionSeconds, RepoLinkedMaxResultRows)

	versions, attributions, err := loader.items(budget).Read(ctx)
	if err != nil {
		return nil, err
	}
	view.versions, view.attributions = versions, attributions
	if err := loader.readBasis(ctx, budget, view); err != nil {
		return nil, err
	}
	if err := loader.readCoverage(ctx, budget, view); err != nil {
		return nil, err
	}
	// One team reads the team rows of the daily tables (oneTeamScope; the four metrics
	// are team-scoped): an item counts for every team that owns a live copy of it. A
	// team set counts an item once when any team of the set owns a live copy of it
	// (CHAOS-10665); the organization reads the org rows: each item once.
	oneTeam := oneTeamScope("team", loader.f)
	teamSet := repoLinkedTeamSet(loader.f)
	var owners map[linkeditems.Address][]workitemmetrics.TeamOwner
	if oneTeam || teamSet {
		if owners, err = loader.items(budget).ReadOwners(ctx, loader.f.Scope.IDs); err != nil {
			return nil, err
		}
	}
	blocked, err := loader.readBlocked(ctx, budget)
	if err != nil {
		return nil, err
	}
	if oneTeam || teamSet {
		coOwned, err := loader.readCoOwnedBlocked(ctx, budget, loader.f.Scope.IDs, versions, owners)
		if err != nil {
			return nil, err
		}
		blocked = append(blocked, coOwned...)
	}
	view.blocked = blocked
	switch {
	case oneTeam:
		view.rowsByDay = linkeditems.TeamRowsByDay(loader.compareStart, loader.endDay, versions, attributions, owners)
	case teamSet:
		// The rows keep the org form (one per primary team of the counted items, as the stored org rows), so a set with no
		// co-owned item outside it reads as before; aggregateLinkedWindow keeps all of them.
		view.setRows = true
		view.rowsByDay = linkeditems.SetRowsByDay(loader.compareStart, loader.endDay, versions, attributions, owners)
	default:
		view.rowsByDay = linkeditems.RowsByDay(loader.compareStart, loader.endDay, versions, attributions)
	}
	if len(versions) == 0 && len(blocked) == 0 {
		view.state = repoLinkNoLinks
	}
	return view, nil
}

// basisQuery is the read of the basis: for each item, the best tier of its in-view links. The ranks are the ones of
// linktier.Rank (one source for every table and reader), never spelled here: an unknown provenance ranks 0 and falls to
// the heuristic bucket, as it did when it ranked with the heuristic tier.
func basisQuery() string {
	rank := fmt.Sprintf("multiIf(provenance = '%[1]s', %[4]d, provenance = '%[2]s', %[5]d, provenance = '%[3]s', %[6]d, 0)",
		linktier.Native, linktier.ExplicitText, linktier.Heuristic,
		linktier.Rank(linktier.Native), linktier.Rank(linktier.ExplicitText), linktier.Rank(linktier.Heuristic))
	best := "maxIf(rank, repo_id IN {link_repo_ids:Array(UUID)})"
	return fmt.Sprintf(`
SELECT work_item_id,
       multiIf(%[1]s = %[2]d, '%[3]s',
               %[1]s = %[4]d, '%[5]s', '%[6]s') AS tier,
       toUInt8(uniqExact(repo_id) > 1) AS multi
FROM (
  SELECT work_item_id, repo_id,
         %[7]s AS rank
  FROM work_graph_issue_pr FINAL
  WHERE org_id = {org_id:String} AND work_item_id IN %[8]s
)
GROUP BY work_item_id`,
		best, linktier.Rank(linktier.Native), linktier.Native,
		linktier.Rank(linktier.ExplicitText), linktier.ExplicitText, linktier.Heuristic,
		rank, linkeditems.Subquery)
}

// readBasis counts the items of the view by the best tier of the links that put
// them there, and the items that are in more than one repository's view (linked
// to pull requests of more than one repository, whichever repositories).
func (loader *repoLinkedLoader) readBasis(ctx context.Context, budget string, view *repoLinkedView) error {
	rows, err := loader.client.Query(ctx, basisQuery()+budget, loader.bindings())
	if err != nil {
		return fmt.Errorf("home: repo-linked basis: %w", err)
	}
	defer rows.Close()
	inView := map[string]bool{}
	for _, v := range view.versions {
		inView[v.Item.WorkItemID] = true
	}
	for rows.Next() {
		var id, tier string
		var multi uint8
		if err := rows.Scan(&id, &tier, &multi); err != nil {
			return fmt.Errorf("home: repo-linked basis scan: %w", err)
		}
		if !inView[id] {
			continue
		}
		switch tier {
		case linktier.Native:
			view.basis.Native++
		case linktier.ExplicitText:
			view.basis.ExplicitText++
		default:
			view.basis.Heuristic++
		}
		if multi == 1 {
			view.multiRepoItems++
		}
	}
	return rows.Err()
}

// readCoverage is the organization's items in the window and how many of them
// have a link to any repository: an item with no link is in no repository's view.
func (loader *repoLinkedLoader) readCoverage(ctx context.Context, budget string, view *repoLinkedView) error {
	rows, err := loader.client.Query(ctx, `
SELECT toInt64(count()), toInt64(countIf(work_item_id IN (
    SELECT work_item_id FROM work_graph_issue_pr FINAL WHERE org_id = {org_id:String})))
FROM (
  SELECT provider, work_item_id
  FROM work_items FINAL
  WHERE org_id = {org_id:String}
    AND created_at < toDateTime64({win_end:Date}, 3, 'UTC')
    AND (status != 'done' OR completed_at >= toDateTime64({win_start:Date}, 3, 'UTC'))
  GROUP BY provider, work_item_id
)`+budget, loader.bindings())
	if err != nil {
		return fmt.Errorf("home: repo-linked coverage: %w", err)
	}
	defer rows.Close()
	if rows.Next() {
		var total, linked int64
		if err := rows.Scan(&total, &linked); err != nil {
			return fmt.Errorf("home: repo-linked coverage scan: %w", err)
		}
		view.coverage = RepoLinkCoverage{LinkedItems: int(linked), ItemsInWindow: int(total)}
	}
	return rows.Err()
}

// readBlocked reads the blocked hours the work_item_state family stores per item
// (newest version of each (day, item)), summed in ClickHouse per (day, team): one row
// per day and team instead of one per item and day. positive counts the items with
// blocked hours that day (a daily blocked row exists only where blocked hours do).
func (loader *repoLinkedLoader) readBlocked(ctx context.Context, budget string) ([]blockedItemRow, error) {
	rows, err := loader.client.Query(ctx, `
SELECT day, team_id, sum(duration_hours), toInt64(countIf(duration_hours > 0))
FROM (
  SELECT day, provider, work_item_id, argMax(team_id, computed_at) AS team_id,
         argMax(duration_hours, computed_at) AS duration_hours
  FROM work_item_blocked_durations_daily
  WHERE org_id = {org_id:String} AND day >= {win_start:Date} AND day < {win_end:Date}
    AND work_item_id IN `+linkeditems.Subquery+`
    AND (provider, work_item_id) IN (SELECT provider, work_item_id FROM work_items FINAL WHERE org_id = {org_id:String})
  GROUP BY day, provider, work_item_id
)
GROUP BY day, team_id`+budget, loader.bindings())
	if err != nil {
		return nil, fmt.Errorf("home: repo-linked blocked: %w", err)
	}
	defer rows.Close()
	var out []blockedItemRow
	for rows.Next() {
		var r blockedItemRow
		if err := rows.Scan(&r.Day, &r.TeamID, &r.Duration, &r.Positive); err != nil {
			return nil, fmt.Errorf("home: repo-linked blocked scan: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// readCoOwnedBlocked reads the blocked hours of the items teams own a stored row of
// (owners: their primary or co-owner rows) that are stored under a team outside
// teams, and keeps an item's hours of a day when a team of teams owns a copy of it
// that passes the day's predicate (linkeditems.LiveOwners): the full hours, as the
// stored team rows of the state durations hold them, once per item. The hours stored
// under a team of teams are readBlocked's. One row per day, for the first team.
func (loader *repoLinkedLoader) readCoOwnedBlocked(
	ctx context.Context, budget string, teams []string, versions []linkeditems.Version, owners map[linkeditems.Address][]workitemmetrics.TeamOwner,
) ([]blockedItemRow, error) {
	seen := map[string]bool{}
	var ids []string
	for address := range owners {
		if !seen[address.WorkItemID] {
			seen[address.WorkItemID] = true
			ids = append(ids, address.WorkItemID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	sort.Strings(ids)
	rows, err := loader.client.Query(ctx, `
SELECT day, work_item_id, argMax(team_id, computed_at) AS team_id, argMax(duration_hours, computed_at) AS duration_hours
FROM work_item_blocked_durations_daily
WHERE org_id = {org_id:String} AND day >= {win_start:Date} AND day < {win_end:Date}
  AND work_item_id IN {owned_item_ids:Array(String)}
  AND work_item_id IN `+linkeditems.Subquery+`
  AND (provider, work_item_id) IN (SELECT provider, work_item_id FROM work_items FINAL WHERE org_id = {org_id:String})
GROUP BY day, provider, work_item_id`+budget, append(loader.bindings(), dhclickhouse.Binding{Name: "owned_item_ids", Value: ids}))
	if err != nil {
		return nil, fmt.Errorf("home: repo-linked co-owned blocked: %w", err)
	}
	defer rows.Close()
	live := map[time.Time]map[string][]workitemmetrics.TeamOwner{}
	byDay := map[time.Time]*blockedItemRow{}
	for rows.Next() {
		var day time.Time
		var id, stored string
		var hours float64
		if err := rows.Scan(&day, &id, &stored, &hours); err != nil {
			return nil, fmt.Errorf("home: repo-linked co-owned blocked scan: %w", err)
		}
		if slices.Contains(teams, normalizeTeamID(stored)) {
			continue
		}
		owned, ok := live[day]
		if !ok {
			owned = linkeditems.LiveOwners(versions, owners, day, day.AddDate(0, 0, 1))
			live[day] = owned
		}
		if len(owned[id]) == 0 {
			continue
		}
		row := byDay[day]
		if row == nil {
			row = &blockedItemRow{Day: day, TeamID: teams[0]}
			byDay[day] = row
		}
		row.Duration += hours
		if hours > 0 {
			row.Positive++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("home: repo-linked co-owned blocked: %w", err)
	}
	out := make([]blockedItemRow, 0, len(byDay))
	for _, row := range byDay {
		out = append(out, *row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Day.Before(out[j].Day) })
	return out, nil
}

// dayValue is one value of a window's aggregate.
type linkedAggregate struct {
	value   float64
	hasData bool
	series  []dayValueRow
}

// aggregateLinkedWindow aggregates the rows of [from, to) the way fetchMetricValue
// and fetchMetricSeries aggregate the daily table: the metric's aggregator over
// the (day, provider, work scope, team) rows, a NULL skipped, no value = no data;
// the series has one point per day with a value.
func (view *repoLinkedView) aggregateLinkedWindow(metric string, from, to time.Time, teamIDs []string) linkedAggregate {
	teamOK := func(id string) bool {
		if len(teamIDs) == 0 {
			return true
		}
		for _, t := range teamIDs {
			if t == id {
				return true
			}
		}
		return false
	}
	var rowCount int
	var sum float64
	var n int
	perDay := map[time.Time]*[2]float64{} // sum, n
	add := func(day time.Time, v float64) {
		sum += v
		n++
		d := perDay[day]
		if d == nil {
			d = &[2]float64{}
			perDay[day] = d
		}
		d[0] += v
		d[1]++
	}
	average := metric == "cycle_time" || metric == "wip_saturation"
	if metric == "blocked_work" {
		for _, r := range view.blocked {
			if r.Day.Before(from) || !r.Day.Before(to) || !teamOK(normalizeTeamID(r.TeamID)) {
				continue
			}
			if r.Positive <= 0 {
				continue
			}
			rowCount++
			add(r.Day, r.Duration)
		}
		// A blocked row exists in the daily table only where blocked hours do.
		if rowCount == 0 {
			return linkedAggregate{}
		}
	} else {
		for day, rows := range view.rowsByDay {
			if day.Before(from) || !day.Before(to) {
				continue
			}
			for _, row := range rows {
				if !view.setRows && !teamOK(row.TeamID) {
					continue
				}
				rowCount++
				switch metric {
				case "cycle_time":
					if row.CycleTimeP50Hours != nil {
						add(day, *row.CycleTimeP50Hours)
					}
				case "throughput":
					add(day, float64(row.ItemsCompleted))
				case "wip_saturation":
					add(day, row.WIPCongestionRatio)
				}
			}
		}
	}
	if rowCount == 0 || n == 0 {
		return linkedAggregate{}
	}
	value := sum
	if average {
		value = sum / float64(n)
	}
	days := make([]time.Time, 0, len(perDay))
	for day := range perDay {
		days = append(days, day)
	}
	sort.Slice(days, func(i, j int) bool { return days[i].Before(days[j]) })
	series := make([]dayValueRow, 0, len(days))
	for _, day := range days {
		d := perDay[day]
		v := d[0]
		if average {
			v = d[0] / d[1]
		}
		series = append(series, dayValueRow{Day: day, Value: v})
	}
	if math.IsNaN(value) {
		return linkedAggregate{}
	}
	return linkedAggregate{value: value, hasData: true, series: series}
}

// normalizeTeamID is the daily job's default for a blocked row's empty team.
func normalizeTeamID(id string) string {
	if id == "" {
		return "unassigned"
	}
	return id
}

// computeRepoLinkedDelta is computeMetricDelta for one of the four work-item
// metrics under a repository filter.
func computeRepoLinkedDelta(ctx context.Context, client QueryClient, spec metricSpec, startDay, endDay, compareStart, compareEnd time.Time, f Filters, orgID string, asOf time.Time) (MetricDelta, error) {
	loader := repoLinkedLoaderFrom(ctx)
	if loader == nil {
		loader = &repoLinkedLoader{
			client: client, f: f, orgID: orgID,
			compareStart: compareStart, compareEnd: compareEnd, startDay: startDay, endDay: endDay, asOf: asOf,
		}
	}
	view, err := loader.load(ctx)
	if err != nil {
		return MetricDelta{}, err
	}
	var teamIDs []string
	if f.Scope.Level == "team" {
		teamIDs = f.Scope.IDs
	}
	current := view.aggregateLinkedWindow(spec.Metric, startDay, endDay, teamIDs)
	previous := view.aggregateLinkedWindow(spec.Metric, compareStart, compareEnd, teamIDs)
	currentValue, previousValue := safeFloat(current.value), safeFloat(previous.value)
	pct := deltarule.Of(currentValue, previousValue, current.hasData, previous.hasData).Pct
	if pct != nil {
		safe := safeFloat(*pct)
		pct = &safe
	}
	// The state is a property of the LINK, not of the metric's value (D5864): "linked"
	// whenever a linked item is in the window, the same word for the four metrics of one
	// request; whether the metric has data follows the daily read's own rule.
	state := view.state
	applied := true
	basis, multi, coverage := view.basis, view.multiRepoItems, view.coverage
	return MetricDelta{
		Metric: spec.Metric, Label: spec.Label, Unit: spec.Unit,
		Value:    safeFloat(spec.Transform(currentValue)),
		DeltaPct: pct, HasData: current.hasData, HasPriorData: previous.hasData,
		PriorValue:        measuredPriorValue(spec, previousValue, current.hasData, previous.hasData),
		Spark:             sparkPoints(current.series, spec.Transform),
		RepoFilterApplied: &applied,

		RepoLinkState:          &state,
		RepoLinkBasis:          &basis,
		RepoLinkMultiRepoItems: &multi,
		RepoLinkCoverage:       &coverage,
	}, nil
}
