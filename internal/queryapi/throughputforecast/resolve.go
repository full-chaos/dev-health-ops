package throughputforecast

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

// noHistoryForecastID is the literal Python puts in forecast_id when a scope has
// no throughput samples at all.
//
// A sentinel rather than a uuid4, and deliberately so: the no-history payload is
// not a forecast, and a client that stores forecast ids must be able to tell the
// two apart without re-deriving the emptiness test. Reproduced exactly -- the UI
// reads this string.
const noHistoryForecastID = "no-history"

// Resolve ports resolve_throughput_forecast.
//
// orgID is the AUTHORIZED org, never the client-supplied `orgId` argument: the
// Python resolver takes org_id from require_org_id(context) and never reads the
// GraphQL argument at all, so the argument is parsed for wire compatibility and
// then ignored. The caller in schema.resolvers.go is what enforces that.
//
// `now` is injected rather than read here so a test can pin the read windows,
// which are wall-clock derived (utc_today() minus history_weeks) and therefore
// move at UTC midnight. Production passes time.Now.
func Resolve(
	ctx context.Context,
	client QueryClient,
	orgID string,
	input model.ThroughputForecastInput,
	now time.Time,
) (*model.ThroughputForecast, error) {
	started := time.Now()

	// Checked BEFORE any query, exactly where Python checks it: a non-positive
	// window is a client error, and issuing seven reads before rejecting it
	// would bill the org for a request that was never going to answer.
	if input.HistoryWeeks <= 0 {
		return nil, fmt.Errorf("throughputForecast: history_weeks must be positive")
	}
	// The team selection is a SET (CHAOS-14376): each id once, in the order of its first use, compared as the team_id
	// predicate compares ids (exact strings). Every read, the one-team view gate and the label below take that set, so
	// [t, t] is the one team t and [t, u, t] the team set [t, u].
	blankOnly := teamscope.BlankOnly(input.TeamIds)
	input.TeamIds = distinctTeamIDs(input.TeamIds)
	if blankOnly {
		// A list of only blank ids names teams and selects none: no row is read, and it is never the whole org.
		backlog := backlogRead{state: model.ThroughputBacklogStateNoRows}
		if input.BacklogSize != nil {
			backlog = backlogRead{size: *input.BacklogSize, state: model.ThroughputBacklogStateSupplied}
		}
		if backlog.size < 0 {
			return nil, fmt.Errorf("throughputForecast: backlog_size must be non-negative")
		}
		return noHistoryForecast(ctx, orgID, input, now, started, nil, backlog, zeroEstimateCoverage(), nil,
			"teamIds names only blank ids: no team is selected, so no rows are read")
	}

	// Single-team scopes carry the team on the result so the UI can label the
	// scope; multi-team and org-wide ones leave it null. Not a filter -- the
	// filter is the team predicate in every query -- purely a label.
	var resultTeamID *string
	if len(input.TeamIds) == 1 {
		teamID := input.TeamIds[0]
		resultTeamID = &teamID
	}

	history, doublySeen, err := loadThroughputHistory(
		ctx, client, orgID, input.TeamIds, input.WorkScopeID, input.HistoryWeeks, now,
	)
	if err != nil {
		return nil, err
	}

	// A caller-supplied backlog short-circuits the read entirely, so a
	// hypothetical backlog can be forecast against real throughput. Note the
	// nil check is on the POINTER: an explicit 0 is a supplied backlog, not an
	// absent one, and must not fall through to the derived value.
	backlog := backlogRead{state: model.ThroughputBacklogStateSupplied}
	if input.BacklogSize != nil {
		backlog.size = *input.BacklogSize
	} else {
		backlog, err = loadBacklog(ctx, client, orgID, input.TeamIds, input.WorkScopeID, input.HistoryWeeks, now)
		if err != nil {
			return nil, err
		}
	}
	backlogSize := backlog.size
	if backlogSize < 0 {
		return nil, fmt.Errorf("throughputForecast: backlog_size must be non-negative")
	}

	// Always fetched (D4373, chris "Keep zero"; D4376): estimateCoverage is built
	// from the estimate_coverage rows themselves and never from the backlog gate.
	// The gate reads a DIFFERENT table (work_item_metrics_daily), so a team whose
	// newest work-item day is old or whose WIP is 0 there used to answer null
	// while its coverage rows said unestimated=1 -- a null that read as "no
	// coverage" over a team that has some. With no coverage rows the answer is
	// the zero object (never null). This departs from the last Python resolver
	// (forecast.py skipped the read at backlog 0), by chris's decision.
	// Ordered before the no-history return because the empty payload carries it.
	coverage, err := loadEstimateCoverage(ctx, client, orgID, input.TeamIds, input.WorkScopeID, input.HistoryWeeks, now)
	if err != nil {
		return nil, err
	}

	if len(history) == 0 {
		return noHistoryForecast(ctx, orgID, input, now, started, resultTeamID, backlog, coverage, doublySeen,
			"no throughput history in the requested window")
	}

	currentWIP, averageWIP, current, err := loadWorkItemOverlay(
		ctx, client, orgID, input.TeamIds, input.WorkScopeID, input.HistoryWeeks, now,
	)
	if err != nil {
		return nil, err
	}
	staleP50, staleP90, stale, err := loadStaleWIP(ctx, client, orgID, input.TeamIds, input.WorkScopeID, input.HistoryWeeks, now)
	if err != nil {
		return nil, err
	}
	review, err := loadReviewOverlay(ctx, client, orgID, input.TeamIds, input.HistoryWeeks, now)
	if err != nil {
		return nil, err
	}
	incident, err := loadIncidentOverlay(ctx, client, orgID, input.TeamIds, input.HistoryWeeks, now)
	if err != nil {
		return nil, err
	}

	result, err := forecastThroughputCapacity(
		history, backlogSize, resultTeamID, input.WorkScopeID, input.HistoryWeeks,
		currentWIP, averageWIP, review.value, incident.value,
	)
	if err != nil {
		return nil, fmt.Errorf("throughputForecast: %w", err)
	}

	// A forecast with history but no usable rolling window answers "we cannot
	// say", and that is a DIFFERENT emptiness from the one above -- it means no
	// window reached two samples, not that no rows exist. Both need a reason in
	// the log or the two are indistinguishable to an operator.
	if result.p50Weeks == nil {
		slog.WarnContext(ctx, "query_api.throughput_forecast.empty",
			"org_id", orgID,
			"scope", scopeLabel(input),
			"history_weeks", input.HistoryWeeks,
			"history_days", len(history),
			"backlog_size", backlogSize,
			"reason", "no rolling window reached the two-sample minimum",
			"duration_ms", time.Since(started).Milliseconds(),
		)
	}

	slog.InfoContext(ctx, "query_api.throughput_forecast.served",
		"org_id", orgID,
		// CHAOS-5450: this resolver's rendering did not change, but it now
		// shares one formatter with the capacity resolvers -- so the label
		// is what proves all three still agree in production, not just in
		// tests.
		"computed_at_format", graphqldate.WireFormatLabel,
		"scope", scopeLabel(input),
		"history_weeks", input.HistoryWeeks,
		"history_days", len(history),
		"backlog_size", backlogSize,
		"insufficient_history", result.insufficientHistory,
		"primary_risk", result.primaryRisk.kind,
		"duration_ms", time.Since(started).Milliseconds(),
	)

	forecast := toModel(uuid.NewString(), now, result, backlog, current, staleP50, staleP90, stale, coverage, review, incident)
	forecast.DoublySeen = doublySeen
	return forecast, nil
}

// noHistoryForecast is the structured no-history answer: insufficientHistory, never null.
func noHistoryForecast(
	ctx context.Context,
	orgID string,
	input model.ThroughputForecastInput,
	now, started time.Time,
	resultTeamID *string,
	backlog backlogRead,
	coverage *estimateCoverage,
	doublySeen []model.DoublySeenDay,
	reason string,
) (*model.ThroughputForecast, error) {
	backlogSize := backlog.size
	windows, err := computeRollingWindows(nil)
	if err != nil {
		return nil, err
	}
	primary, wip, review, incident := computeRiskOverlays(0, 0, 0, 0)
	// A structured payload, NOT null: "no data yet" and "the query failed"
	// are different answers, and a null would make a new team indistinguish-
	// able from a broken one.
	empty := forecastResult{
		teamID:              resultTeamID,
		workScopeID:         input.WorkScopeID,
		backlogSize:         backlogSize,
		historyWeeks:        input.HistoryWeeks,
		rollingWindows:      windows,
		primaryRisk:         primary,
		wipCongestion:       wip,
		reviewBottleneck:    review,
		incidentLoad:        incident,
		insufficientHistory: true,
	}
	// The silently-empty result gets its reason in the log. Without this a
	// scope that has simply never reported is indistinguishable, in the
	// process log, from one whose predicate is wrong.
	slog.WarnContext(ctx, "query_api.throughput_forecast.empty",
		"org_id", orgID,
		"team_count", len(input.TeamIds),
		"work_scope_set", input.WorkScopeID != nil && *input.WorkScopeID != "",
		"history_weeks_bucket", countBucket(input.HistoryWeeks),
		"backlog_size_bucket", countBucket(backlogSize),
		"reason", reason,
		"duration_ms", time.Since(started).Milliseconds(),
	)
	// staleWip is deliberately NOT loaded on this path: Python passes only
	// estimate_coverage into _result_to_output here, so the field is absent
	// rather than merely empty.
	// No current WIP is read on this path either: the overlay is computed from zeros, so it is NO_ROWS.
	// Nor is a review or incident read: those two are NO_ROWS as well.
	forecast := toModel(noHistoryForecastID, now, empty, backlog, newestDayRead{state: model.NewestDayStateNoRows},
		nil, nil, newestDayRead{}, coverage,
		overlayRead{state: model.NewestDayStateNoRows}, overlayRead{state: model.NewestDayStateNoRows})
	forecast.DoublySeen = doublySeen
	return forecast, nil
}

// distinctTeamIDs is a team selection as a set: each id once, in the order of its first use. Blank ids are not teams.
func distinctTeamIDs(ids []string) []string {
	var out []string
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, repeated := seen[id]; repeated || strings.TrimSpace(id) == "" {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// countBucket logs a request-derived count as a constant bucket, never the value.
func countBucket(n int) string {
	switch {
	case n <= 0:
		return "0"
	case n < 10:
		return "1-9"
	case n < 100:
		return "10-99"
	case n < 1000:
		return "100-999"
	default:
		return "1000+"
	}
}

// scopeLabel renders the request's scope for a log line.
//
// The team ids are the caller's own selection, already authorized against this
// org by the envelope -- but the count is logged rather than the ids past a
// handful, so a 500-team selection cannot turn one log line into a page of
// output.
func scopeLabel(input model.ThroughputForecastInput) string {
	var parts []string
	switch {
	case len(input.TeamIds) == 0:
		parts = append(parts, "teams=org-wide")
	case len(input.TeamIds) <= 4:
		parts = append(parts, "teams="+strings.Join(input.TeamIds, ","))
	default:
		parts = append(parts, "teams="+strconv.Itoa(len(input.TeamIds))+" selected")
	}
	if input.WorkScopeID != nil && *input.WorkScopeID != "" {
		parts = append(parts, "scope="+*input.WorkScopeID)
	}
	return strings.Join(parts, " ")
}

// toModel maps a kernel result onto the GraphQL type, mirroring
// _result_to_output field for field.
func toModel(
	forecastID string,
	computedAt time.Time,
	result forecastResult,
	backlog backlogRead,
	current newestDayRead,
	staleP50, staleP90 *float64,
	stale newestDayRead,
	coverage *estimateCoverage,
	review, incident overlayRead,
) *model.ThroughputForecast {
	windows := make([]model.ThroughputRollingWindow, 0, len(result.rollingWindows))
	for _, window := range result.rollingWindows {
		windows = append(windows, model.ThroughputRollingWindow{
			WindowWeeks:          window.windowWeeks,
			MeanWeeklyThroughput: window.meanWeeklyThroughput,
			// The COUNT, not the samples: the distribution itself is never put
			// on the wire, only how much of it there was.
			SampleCount:         len(window.samples),
			InsufficientHistory: window.insufficientHistory,
		})
	}

	forecast := &model.ThroughputForecast{
		ForecastID:              forecastID,
		ComputedAt:              graphqldate.RFC3339UTC(computedAt),
		TeamID:                  result.teamID,
		WorkScopeID:             result.workScopeID,
		BacklogSize:             result.backlogSize,
		BacklogState:            backlog.state,
		HistoryWeeks:            result.historyWeeks,
		P50Weeks:                result.p50Weeks,
		P75Weeks:                result.p75Weeks,
		P90Weeks:                result.p90Weeks,
		RollingWindows:          windows,
		PrimaryRisk:             overlayToModel(result.primaryRisk),
		WipCongestion:           overlayToModel(result.wipCongestion),
		WipCongestionState:      current.state,
		WipCongestionAsOfDay:    dateOrNil(current.asOfDay),
		WipCongestionGrainCount: current.grains,
		ReviewBottleneck:        overlayToModel(result.reviewBottleneck),
		ReviewBottleneckState:   review.state,
		IncidentLoad:            overlayToModel(result.incidentLoad),
		IncidentLoadState:       incident.state,
		InsufficientHistory:     result.insufficientHistory,
	}

	if backlog.asOfDay != nil {
		day := graphqldate.New(*backlog.asOfDay)
		forecast.BacklogAsOfDay = &day
	}

	// CHAOS-14142: the reason is the state itself when the read is not a healthy measurement, so a client that
	// discloses a partial answer reads one nullable field. MEASURED and SUPPLIED carry none.
	if backlog.state == model.ThroughputBacklogStateStale || backlog.state == model.ThroughputBacklogStateNoRows {
		reason := string(backlog.state)
		forecast.DegradedReason = &reason
	}

	// Absent when BOTH ages are null, exactly as _load_stale_wip returns None
	// there. An object carrying two nulls is a different answer from no object. asOfDay is Date!, so a read with
	// no oldest newest day serves no object either, never a zero Date.
	if (staleP50 != nil || staleP90 != nil) && stale.asOfDay != nil {
		forecast.StaleWip = &model.ThroughputStaleWip{
			P50AgeHours: staleP50,
			P90AgeHours: staleP90,
			State:       stale.state,
			AsOfDay:     graphqldate.New(*stale.asOfDay),
			GrainCount:  stale.grains,
		}
	}
	if coverage != nil {
		forecast.EstimateCoverage = &model.ThroughputEstimateCoverage{
			Ratio:            coverage.ratio,
			EstimatedCount:   coverage.estimatedCount,
			UnestimatedCount: coverage.unestimatedCount,
			BacklogSize:      coverage.backlogSize,
			GrainCount:       coverage.grainCount,
			State:            coverage.newest.state,
			AsOfDay:          dateOrNil(coverage.newest.asOfDay),
		}
	}
	return forecast
}

// dateOrNil is the served day of a read, or null when the read has none.
func dateOrNil(moment *time.Time) *graphqldate.Date {
	if moment == nil {
		return nil
	}
	day := graphqldate.New(*moment)
	return &day
}

func overlayToModel(overlay riskOverlay) *model.ThroughputRiskOverlay {
	return &model.ThroughputRiskOverlay{
		Kind:      overlay.kind,
		Score:     overlay.score,
		Label:     overlay.label,
		Value:     overlay.value,
		Threshold: overlay.threshold,
		Active:    overlay.active,
	}
}
