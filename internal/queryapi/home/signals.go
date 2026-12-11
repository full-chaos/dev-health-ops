// Pure response-shaping logic -- ports every function in
// api/services/home.py that has no I/O of its own: metric-signal
// construction, severity/confidence scoring, health-state and
// limiting-factor summarisation, and the fixed tiles map. Every
// function here is a direct, verbatim port; see each one's own doc
// comment for its Python source line range.
package home

import (
	"encoding/json"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/api/wiretime"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/deltarule"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/scopelabel"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// SignalCategory values ported from home.py's SignalCategory Literal
// (services/home.py:61).
const (
	CategoryDelivery   = "delivery"
	CategoryDurability = "durability"
	CategoryWellbeing  = "wellbeing"
	CategoryDynamics   = "dynamics"
	CategoryAI         = "ai"
)

var lowerIsBetter = map[string]bool{
	"cycle_time":          true,
	"review_latency":      true,
	"churn":               true,
	"wip_saturation":      true,
	"blocked_work":        true,
	"change_failure_rate": true,
	"rework_ratio":        true,
	"pr_rework_ratio":     true,
	"compounding_risk":    true,
}

// LowerIsBetter reports whether a smaller value of the home metric is the good
// direction. A metric that is not listed (throughput, deploy_freq, ci_success)
// is higher-is-better. The set is kept equal to the web metric catalog's
// `lowerIsBetter` polarity (see polarity_test.go).
func LowerIsBetter(metric string) bool {
	return lowerIsBetter[metric]
}

var metricCategories = map[string]string{
	"cycle_time":          CategoryDelivery,
	"review_latency":      CategoryDynamics,
	"throughput":          CategoryDelivery,
	"deploy_freq":         CategoryDelivery,
	"churn":               CategoryDurability,
	"wip_saturation":      CategoryDynamics,
	"blocked_work":        CategoryDelivery,
	"change_failure_rate": CategoryDurability,
	"rework_ratio":        CategoryDurability,
	"pr_rework_ratio":     CategoryDurability,
	"ci_success":          CategoryDurability,
	"compounding_risk":    CategoryDurability,
}

// direction ports _direction (services/home.py:301-306).
func direction(pctChange float64) string {
	if pctChange > 0 {
		return "rose"
	}
	if pctChange < 0 {
		return "fell"
	}
	return "held steady"
}

// Percent returns the delta's percent when it is a statement: both windows
// measured and the percent defined (deltarule.KindPct). ok is false for a
// window without a value and for a rise from a measured 0.
func (d MetricDelta) Percent() (float64, bool) {
	if !deltarule.Complete(d.HasData, d.HasPriorData) || d.DeltaPct == nil {
		return 0, false
	}
	return *d.DeltaPct, true
}

// FromZero reports whether both windows are measured, the prior is a measured
// 0 and the current value is not: the percent is undefined (null).
func (d MetricDelta) FromZero() bool {
	return deltarule.Complete(d.HasData, d.HasPriorData) && d.DeltaPct == nil
}

// MoveWords states the move of a delta that is a statement (percent or from a
// measured zero), for the summary and the constraint: "fell 50%", "held steady
// 0%" (a true 0 % between two measured values) or, from a measured 0, "rose
// from 0 to 5 loc" (absolute values: no percent, no "steady").
func MoveWords(d MetricDelta) string {
	if pct, ok := d.Percent(); ok {
		return direction(pct) + " " + formatDeltaWords(pct)
	}
	verb := "rose"
	if d.Value < 0 {
		verb = "fell"
	}
	return fmt.Sprintf("%s from %s to %s", verb, formatValue(0, d.Unit), formatValue(d.Value, d.Unit))
}

// namesDrivers says whether the summary sentence of a delta names the drivers of its
// move: not for a measured move of exactly 0 % (CHAOS-9139, D5900).
func namesDrivers(d MetricDelta) bool {
	pct, ok := d.Percent()
	return !(ok && pct == 0)
}

// formatDeltaWords ports _format_delta (services/home.py:309-310).
func formatDeltaWords(deltaPct float64) string {
	return fmt.Sprintf("%.0f%%", absFloat(deltaPct))
}

// The words of the Home prose for a requested scope that has no display name.
// ONE place: a wording change is one edit here (the phrases are provisional,
// they are on the wording list with the empty-state texts). The noun follows the
// LEVEL of the requested scope.
const (
	scopeUnnamedPrefix        = "the selected "
	scopeOtherPrefix          = "other "
	recommendationUnnamedTeam = scopelabel.UnnamedTeam
	riskUnnamedRepository     = scopelabel.UnnamedRepository
)

// scopeNouns is the singular and plural noun of each scope level.
var scopeNouns = map[string][2]string{
	"team":      {"team", "teams"},
	"repo":      {"repository", "repositories"},
	"service":   {"service", "services"},
	"developer": {"developer", "developers"},
}

func scopeNoun(level string, n int) string {
	nouns, ok := scopeNouns[level]
	if !ok {
		nouns = [2]string{"scope", "scopes"}
	}
	if n == 1 {
		return nouns[0]
	}
	return nouns[1]
}

// uniqueIDs keeps the first of each id, in order, and drops the empty ones.
func uniqueIDs(ids []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

// primaryScopeLabel ports _primary_scope_label (services/home.py:313-316), but
// the label is a NAME, never the id (CHAOS-9116): the display names of the
// requested scope ids (each id once) joined by ", ". An id with no name is never
// printed and never hidden: "<names> and N other <noun>". When none has a name,
// "the selected <noun>". Without ids it is the level, as before.
func primaryScopeLabel(f Filters) string {
	ids := uniqueIDs(f.Scope.IDs)
	if len(ids) == 0 {
		return f.Scope.Level
	}
	var named []string
	seenName := map[string]bool{}
	unnamed := 0
	for _, id := range ids {
		name, ok := f.Scope.names[id]
		if !ok {
			unnamed++
			continue
		}
		if !seenName[name] {
			seenName[name] = true
			named = append(named, name)
		}
	}
	if len(named) == 0 {
		return scopeUnnamedPrefix + scopeNoun(f.Scope.Level, unnamed)
	}
	label := strings.Join(named, ", ")
	if unnamed > 0 {
		label += fmt.Sprintf(" and %d %s%s", unnamed, scopeOtherPrefix, scopeNoun(f.Scope.Level, unnamed))
	}
	return label
}

// rawScopeKey is the request scope as the structured fields carry it (signal
// ids, evidence links): the ids joined, or the level. It is not prose.
func rawScopeKey(f Filters) string {
	if len(f.Scope.IDs) > 0 {
		return strings.Join(f.Scope.IDs, ",")
	}
	return f.Scope.Level
}

// signalDirection ports _signal_direction (services/home.py:319-324).
func signalDirection(delta float64) string {
	if delta > 1 {
		return "up"
	}
	if delta < -1 {
		return "down"
	}
	return "flat"
}

// metricImpact ports _metric_impact (services/home.py:333-341).
func metricImpact(metric string, delta float64) float64 {
	dir := signalDirection(delta)
	if dir == "flat" {
		return 0.0
	}
	magnitude := absFloat(delta)
	worsened := (lowerIsBetter[metric] && delta > 0) || (!lowerIsBetter[metric] && delta < 0)
	if worsened {
		return magnitude
	}
	return magnitude * 0.35
}

// severityForImpact ports _severity_for_impact (services/home.py:344-351).
func severityForImpact(impact float64) string {
	if impact >= 60 {
		return "critical"
	}
	if impact >= 35 {
		return "high"
	}
	if impact >= 15 {
		return "medium"
	}
	return "low"
}

// severityRank ports _severity_rank (services/home.py:354-355).
func severityRank(severity string) int {
	switch severity {
	case "critical":
		return 4
	case "high":
		return 3
	case "medium":
		return 2
	case "low":
		return 1
	default:
		return 0
	}
}

// confidenceFromEvidence ports _confidence_from_evidence
// (services/home.py:358-366).
func confidenceFromEvidence(evidenceCount int, coveragePct *float64) string {
	coverage := 0.0
	if coveragePct != nil {
		coverage = *coveragePct
	}
	if evidenceCount >= 7 && coverage >= 75 {
		return "high"
	}
	if evidenceCount >= 2 && coverage >= 40 {
		return "medium"
	}
	return "low"
}

// formatValue ports _format_value (services/home.py:369-373), and then groups
// the digits of the whole part in threes with a comma (CHAOS-8178): the web
// shows these strings as served and does not parse or re-format them, so
// "3387254 loc" was what a reader saw. DECLARED DIVERGENCE from the Python
// reference, which wrote no separator; it changes every served value of 1,000
// or more and no other.
func formatValue(value float64, unit string) string {
	suffix := ""
	if unit != "" {
		suffix = " " + unit
	}
	if absFloat(value) >= 100 || value == float64(int64(value)) {
		return groupThousands(fmt.Sprintf("%.0f", value)) + suffix
	}
	return groupThousands(fmt.Sprintf("%.1f", value)) + suffix
}

// groupThousands puts a comma between each group of three digits of the whole
// part of a plain decimal number ("-1234567.8" -> "-1,234,567.8"). The sign
// and the fraction are kept as they are. A text that is not a plain decimal
// number (for example "NaN" or "+Inf", which %f writes for a non-finite
// value) is returned unchanged.
func groupThousands(number string) string {
	sign, digits := "", number
	if strings.HasPrefix(digits, "-") {
		sign, digits = "-", digits[1:]
	}
	whole, fraction := digits, ""
	if dot := strings.IndexByte(digits, '.'); dot >= 0 {
		whole, fraction = digits[:dot], digits[dot:]
	}
	if len(whole) <= 3 {
		return number
	}
	for _, r := range whole {
		if r < '0' || r > '9' {
			return number
		}
	}
	var grouped strings.Builder
	grouped.Grow(len(number) + len(whole)/3)
	grouped.WriteString(sign)
	head := len(whole) % 3
	if head > 0 {
		grouped.WriteString(whole[:head])
	}
	for index := head; index < len(whole); index += 3 {
		if index > 0 {
			grouped.WriteByte(',')
		}
		grouped.WriteString(whole[index : index+3])
	}
	grouped.WriteString(fraction)
	return grouped.String()
}

// formatDeltaValue ports _format_delta_value (services/home.py:376-379).
func formatDeltaValue(delta *float64) *string {
	if delta == nil {
		return nil
	}
	s := fmt.Sprintf("%+.0f%%", *delta)
	return &s
}

// evidenceLink ports _evidence_link (services/home.py:382-389).
func evidenceLink(metric string, f Filters) string {
	return fmt.Sprintf(
		"/api/v1/explain?metric=%s&scope_type=%s&scope_id=%s&range_days=%d&compare_days=%d",
		metric, f.Scope.Level, primaryScopeID(f), f.Time.RangeDays, f.Time.CompareDays,
	)
}

// primaryScopeID ports _primary_scope_id (services/home.py:1266-1269).
func primaryScopeID(f Filters) string {
	if len(f.Scope.IDs) > 0 {
		return f.Scope.IDs[0]
	}
	return ""
}

var metricActions = map[string]string{
	"cycle_time":          "Inspect the slowest stage and rebalance active work before adding scope.",
	"review_latency":      "Rebalance reviewer rotation and clear stale review queues.",
	"throughput":          "Review WIP and dependency queues before changing delivery commitments.",
	"deploy_freq":         "Check release blockers and restore the smallest safe deployment path.",
	"churn":               "Inspect hotspots and stabilize rework loops before expanding the change set.",
	"wip_saturation":      "Set a short-term WIP limit and finish active items before starting more.",
	"blocked_work":        "Triage blocked items by owner and unblock the oldest high-impact queue first.",
	"change_failure_rate": "Inspect recent failed changes and tighten pre-release checks around the common failure mode.",
	"rework_ratio":        "Review reopened or rewritten work and pick one root-cause experiment.",
	"ci_success":          "Inspect failing pipelines and restore the most common broken check first.",
	"compounding_risk":    "Inspect the highest-risk scope and reduce the strongest component before adding scope.",
}

const defaultMetricAction = "Inspect supporting evidence and choose one reversible operating experiment."

// actionForMetric ports _action_for_metric (services/home.py:392-409).
func actionForMetric(metric string) string {
	if action, ok := metricActions[metric]; ok {
		return action
	}
	return defaultMetricAction
}

var metricReasons = map[string]string{
	"cycle_time":          "longer cycle time suggests delivery work may spend more time waiting than moving.",
	"review_latency":      "review queues shape how quickly teams can learn from completed work.",
	"throughput":          "throughput movement changes the team's ability to keep commitments credible.",
	"deploy_freq":         "deployment cadence suggests whether finished work can reach users smoothly.",
	"churn":               "higher churn suggests effort may be cycling through rework rather than durable progress.",
	"wip_saturation":      "saturation suggests active work may exceed the team's coordination capacity.",
	"blocked_work":        "blocked time suggests dependencies may be consuming delivery capacity.",
	"change_failure_rate": "failed changes suggest reliability work may be competing with delivery.",
	"rework_ratio":        "rework suggests unclear requirements or fragile implementation paths may be taxing focus.",
	"ci_success":          "CI health suggests whether the delivery path is dependable.",
	"compounding_risk":    "compounding risk combines churn, complexity, ownership, and review pressure into one persisted signal.",
}

var movementWords = map[string]string{"up": "rising", "down": "falling", "flat": "flat"}

// whyPartsForMetric returns the parts of the why-it-matters sentence of a
// metric (services/home.py:412-434).
func whyPartsForMetric(metric, label, dir string) WhyParts {
	reason, ok := metricReasons[metric]
	if !ok {
		reason = fmt.Sprintf("%s movement suggests an operating signal to inspect.", label)
	}
	return WhyParts{Label: label, Movement: movementWords[dir], Reason: reason}
}

// whyForMetric ports _why_for_metric (services/home.py:412-434).
func whyForMetric(metric, label, dir string) string {
	parts := whyPartsForMetric(metric, label, dir)
	return fmt.Sprintf("%s appears %s; %s", parts.Label, parts.Movement, parts.Reason)
}

// coveragePctFromCoverage ports _coverage_pct_from_coverage
// (services/home.py:437-441).
func coveragePctFromCoverage(coverage map[string]float64) *float64 {
	if len(coverage) == 0 {
		return nil
	}
	sum := 0.0
	for _, v := range coverage {
		sum += v
	}
	avg := sum / float64(len(coverage))
	return &avg
}

// BuildDataConfidence ports build_data_confidence (services/home.py:444-473).
func BuildDataConfidence(coverage map[string]float64, sources map[string]string) DataConfidence {
	coveragePct := coveragePctFromCoverage(coverage)
	var connected, missing []string
	for source, status := range sources {
		if status == "ok" {
			connected = append(connected, source)
		} else {
			missing = append(missing, source)
		}
	}
	sort.Strings(connected)
	sort.Strings(missing)
	if connected == nil {
		connected = []string{}
	}
	if missing == nil {
		missing = []string{}
	}

	var level string
	switch {
	case coveragePct != nil && *coveragePct >= 75 && len(missing) == 0:
		level = "high"
	case coveragePct != nil && *coveragePct >= 40 && len(connected) > 0:
		level = "medium"
	default:
		level = "low"
	}

	caveats := []string{}
	if len(missing) > 0 {
		caveats = append(caveats, "Some source freshness checks are missing or stale.")
	}
	if coveragePct == nil {
		caveats = append(caveats, "Coverage could not be computed from available lineage fields.")
	} else if *coveragePct < 60 {
		caveats = append(caveats, "Coverage appears partial; treat cockpit signals as directional.")
	}

	return DataConfidence{
		Level:            level,
		CoveragePct:      coveragePct,
		ConnectedSources: connected,
		MissingSources:   missing,
		Caveats:          caveats,
	}
}

// BuildMetricSignals ports build_metric_signals (services/home.py:476-511).
func BuildMetricSignals(deltas []MetricDelta, f Filters, dataConfidence DataConfidence) []Signal {
	signals := make([]Signal, 0, len(deltas))
	for _, delta := range deltas {
		if !delta.HasData {
			continue
		}
		// The percent and the delta text are derived from the delta, so they exist
		// only when it states a move between two measured values (deltarule). With
		// no value in a window there is no trend. The prior value is not derived: it
		// is the comparison window's stored value (CHAOS-9817), shown whenever that
		// window has one. From a measured 0 the delta is the change in absolute
		// values and the direction is the sign of the current value (CHAOS-9063).
		pct, hasPct := delta.Percent()
		fromZero := delta.FromZero()
		complete := hasPct || fromZero
		dir := "flat"
		impact := 0.0
		var priorValueStr, deltaStr *string
		switch {
		case hasPct:
			dir = signalDirection(pct)
			impact = metricImpact(delta.Metric, pct)
			deltaStr = formatDeltaValue(&pct)
		case fromZero:
			dir = "up"
			if delta.Value < 0 {
				dir = "down"
			}
			change := "+" + formatValue(delta.Value, delta.Unit)
			if delta.Value < 0 {
				change = formatValue(delta.Value, delta.Unit)
			}
			deltaStr = &change
		}
		if delta.PriorValue != nil {
			s := formatValue(*delta.PriorValue, delta.Unit)
			priorValueStr = &s
		}
		evidenceCount := len(delta.Spark)
		evidenceRefStr := evidenceLink(delta.Metric, f)

		category := metricCategories[delta.Metric]
		if category == "" {
			category = CategoryDelivery
		}

		title := fmt.Sprintf("%s appears %s", delta.Label, dir)
		whyParts := whyPartsForMetric(delta.Metric, delta.Label, dir)
		why := whyForMetric(delta.Metric, delta.Label, dir)
		if !complete {
			title = fmt.Sprintf("%s has no prior period to compare", delta.Label)
			why = fmt.Sprintf("%s has a value in this window and none in the prior one, so no trend is stated.", delta.Label)
		}
		signals = append(signals, Signal{
			ID:                fmt.Sprintf("metric:%s", delta.Metric),
			Title:             title,
			ClaimSubject:      delta.Label,
			Metric:            delta.Metric,
			CurrentValue:      formatValue(delta.Value, delta.Unit),
			PriorValue:        priorValueStr,
			Delta:             deltaStr,
			Direction:         dir,
			Severity:          severityForImpact(impact),
			Confidence:        confidenceFromEvidence(evidenceCount, dataConfidence.CoveragePct),
			AffectedScope:     primaryScopeLabel(f),
			EvidenceCount:     evidenceCount,
			WhyItMatters:      why,
			Why:               &whyParts,
			RecommendedAction: actionForMetric(delta.Metric),
			EvidenceRef:       &evidenceRefStr,
			Category:          category,

			RepoFilterApplied: delta.RepoFilterApplied,
		})
	}
	return RankSignals(signals)
}

// AttachSignalAttribution adds one work-item-attribution distribution to the
// Home metrics that are backed by work-item data. It deliberately leaves
// repository metrics, recommendations, and risk signals without this
// attribution: their team relationship comes from a different source.
func AttachSignalAttribution(signals []Signal, attribution *SignalAttribution) []Signal {
	if attribution == nil {
		return signals
	}
	for i := range signals {
		if isWorkItemMetric(signals[i].Metric) {
			signals[i].Attribution = attribution
		}
	}
	return signals
}

func isWorkItemMetric(metric string) bool {
	switch metric {
	case "cycle_time", "throughput", "wip_saturation", "blocked_work":
		return true
	default:
		return false
	}
}

// deltaMagnitude ports _rank_signals's own local _delta_magnitude
// (services/home.py:515-521).
func deltaMagnitude(s Signal) float64 {
	if s.Delta == nil || *s.Delta == "" {
		return 0.0
	}
	trimmed := strings.TrimSuffix(*s.Delta, "%")
	v, err := strconv.ParseFloat(trimmed, 64)
	if err != nil {
		return 0.0
	}
	return absFloat(v)
}

// RankSignals ports _rank_signals (services/home.py:514-531): a stable
// descending sort by (severity_rank, delta_magnitude, evidence_count).
// Go's sort.SliceStable preserves input order for equal keys, matching
// Python's sorted(..., reverse=True) stability guarantee.
func RankSignals(signals []Signal) []Signal {
	out := make([]Signal, len(signals))
	copy(out, signals)
	sort.SliceStable(out, func(i, j int) bool {
		si, sj := out[i], out[j]
		ri, rj := severityRank(si.Severity), severityRank(sj.Severity)
		if ri != rj {
			return ri > rj
		}
		mi, mj := deltaMagnitude(si), deltaMagnitude(sj)
		if mi != mj {
			return mi > mj
		}
		return si.EvidenceCount > sj.EvidenceCount
	})
	return out
}

// BuildHealthState ports build_health_state (services/home.py:534-563).
func BuildHealthState(signals []Signal, dataConfidence DataConfidence, asOf *time.Time) HealthState {
	if len(signals) == 0 {
		status := "healthy"
		if dataConfidence.Level == "low" {
			status = "watch"
		}
		return HealthState{
			Status:   status,
			Headline: "Cockpit signals appear sparse",
			Summary:  "Available data suggests watching coverage before making operating changes.",
			AsOf:     (*wiretime.NaiveDateTime)(asOf),
		}
	}
	top := signals[0]
	var status string
	switch {
	case top.Severity == "critical":
		status = "critical"
	case top.Severity == "high":
		status = "at_risk"
	case top.Severity == "medium" || dataConfidence.Level == "low":
		status = "watch"
	default:
		status = "healthy"
	}
	return HealthState{
		Status:   status,
		Headline: fmt.Sprintf("%s across %s", top.Title, top.AffectedScope),
		Summary:  healthSummary(top),
		AsOf:     (*wiretime.NaiveDateTime)(asOf),
	}
}

// healthSummary is the health-state summary: the strongest signal's
// why-it-matters under one hedge word of its own. A signal with no parts
// (a recommendation) is quoted whole.
func healthSummary(top Signal) string {
	if top.Why == nil {
		return fmt.Sprintf("The strongest signal suggests %s", top.WhyItMatters)
	}
	return fmt.Sprintf("The strongest signal suggests %s is %s; %s", top.Why.Label, top.Why.Movement, top.Why.Reason)
}

// BuildLimitingFactor ports build_limiting_factor (services/home.py:566-576).
func BuildLimitingFactor(signals []Signal) LimitingFactor {
	if len(signals) == 0 {
		return DefaultLimitingFactor()
	}
	top := signals[0]
	subject := top.ClaimSubject
	if subject == "" {
		subject = top.Title
	}
	return LimitingFactor{
		Claim:             fmt.Sprintf("%s appears to be the current limiting factor.", subject),
		WhyItMatters:      top.WhyItMatters,
		RecommendedAction: top.RecommendedAction,
		Confidence:        top.Confidence,
		EvidenceRef:       top.EvidenceRef,
	}
}

// parseRecommendationEvidence ports _parse_recommendation_evidence
// (services/home.py:579-589): raw is the ClickHouse row's
// latest_evidence_json string (a JSON-encoded list); a malformed or
// non-list-of-objects value degrades to an empty list, matching
// Python's own except/comprehension-filter behaviour.
func parseRecommendationEvidence(raw string) []map[string]any {
	if raw == "" {
		return nil
	}
	var parsed []any
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return nil
	}
	out := make([]map[string]any, 0, len(parsed))
	for _, item := range parsed {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

// RecommendationRow is one deduped row of the recommendations_daily
// reader (queries_signals.go), matching the fields
// _recommendation_signal (services/home.py:592-633) reads.
type RecommendationRow struct {
	TeamID          string
	RuleID          string
	LatestSeverity  string
	LatestTitle     string
	LatestRationale string
	LatestSuccess   string
	LatestEvidence  string
	// TeamName is the display name of TeamID, resolved by BuildResponse; empty
	// when the team has none (the signal then says "a team", never the id).
	TeamName string
}

// RecommendationSignal ports _recommendation_signal
// (services/home.py:592-633). Returns ok=false for a row with an empty
// title, matching Python's `if not title: return None`.
func RecommendationSignal(row RecommendationRow, f Filters, dataConfidence DataConfidence) (Signal, bool) {
	title := strings.TrimSpace(row.LatestTitle)
	if title == "" {
		return Signal{}, false
	}
	rawSeverity := row.LatestSeverity
	if rawSeverity == "" {
		rawSeverity = "warning"
	}
	severity := "medium"
	if rawSeverity == "critical" {
		severity = "critical"
	}
	evidence := parseRecommendationEvidence(row.LatestEvidence)
	ruleID := row.RuleID
	if ruleID == "" {
		ruleID = "recommendation"
	}
	teamID := row.TeamID
	affectedScope := row.TeamName
	if teamID == "" {
		teamID = rawScopeKey(f)
		affectedScope = primaryScopeLabel(f)
	} else if affectedScope == "" {
		affectedScope = recommendationUnnamedTeam
	}
	whyItMatters := row.LatestRationale
	if whyItMatters == "" {
		whyItMatters = "A persisted recommendation suggests this operating pattern needs attention."
	}
	recommendedAction := row.LatestSuccess
	if recommendedAction == "" {
		recommendedAction = "Choose one reversible experiment and inspect the evidence trail."
	}
	var evidenceRef *string
	if teamID != "" {
		s := fmt.Sprintf("/api/graphql?query=recommendations&team=%s", teamID)
		evidenceRef = &s
	}
	currentValue := formatValue(float64(len(evidence)), "refs")
	return Signal{
		ID:                fmt.Sprintf("recommendation:%s:%s", ruleID, teamID),
		Title:             title,
		Metric:            ruleID,
		CurrentValue:      currentValue,
		Direction:         "flat",
		Severity:          severity,
		Confidence:        confidenceFromEvidence(len(evidence), dataConfidence.CoveragePct),
		AffectedScope:     affectedScope,
		EvidenceCount:     len(evidence),
		WhyItMatters:      whyItMatters,
		RecommendedAction: recommendedAction,
		EvidenceRef:       evidenceRef,
		Category:          CategoryDynamics,
	}, true
}

var bareUUIDRe = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// looksLikeUUID ports _looks_like_uuid (services/home.py:642-644).
func looksLikeUUID(value string) bool {
	return bareUUIDRe.MatchString(strings.TrimSpace(value))
}

// RiskRow is one deduped row of the compounding_risk_daily reader
// (queries_signals.go), matching the fields _risk_signal (services/home.py:
// 716-768) reads, plus the resolved display name from
// resolveScopeLabels.
type RiskRow struct {
	Scope            string
	ScopeID          string
	Score            *float64
	Severity         string
	ScopeDisplayName string
	// Coverage is the share of the score's weight that was present (read from
	// the stored weights and component norms); nil when the row has no score.
	Coverage *float64
}

// RiskSignal ports _risk_signal (services/home.py:716-768).
func RiskSignal(row RiskRow, f Filters, dataConfidence DataConfidence) (Signal, bool) {
	if row.Score == nil {
		return Signal{}, false
	}
	currentValue := *row.Score * 100.0
	rawSeverity := strings.ToLower(row.Severity)
	if rawSeverity == "" {
		rawSeverity = "low"
	}
	severityMap := map[string]string{"high": "high", "elevated": "medium", "low": "low", "unknown": "low"}
	severity, ok := severityMap[rawSeverity]
	if !ok {
		severity = "low"
	}
	scopeID := strings.TrimSpace(row.ScopeID)
	scopeType := strings.TrimSpace(row.Scope)
	if scopeType == "" {
		scopeType = f.Scope.Level
	}
	if scopeType == "" {
		scopeType = "repo"
	}

	// B7: controlled empty/flat state -- absent scope_id suppresses the signal.
	if scopeID == "" {
		return Signal{}, false
	}

	// A8: no bare UUID in any label or headline field.
	entityName := row.ScopeDisplayName
	if looksLikeUUID(entityName) {
		return Signal{}, false
	}
	if entityName == "" {
		// No name (none stored, the id as its own name, or the read failed): the
		// signal says so in words, it never prints the id (CHAOS-9116).
		entityName = riskUnnamedRepository
		if scopeType == "team" {
			entityName = recommendationUnnamedTeam
		}
	}

	affectedScope := scopeType + "s"
	riskWhy := whyPartsForMetric("compounding_risk", "Compounding Risk", "flat")
	return Signal{
		ID:                fmt.Sprintf("risk:%s:%s", scopeType, scopeID),
		Title:             fmt.Sprintf("Compounding risk appears %s for %s", rawSeverity, entityName),
		ClaimSubject:      fmt.Sprintf("Compounding risk for %s", entityName),
		Metric:            "compounding_risk",
		CurrentValue:      formatValue(currentValue, "%"),
		Direction:         "flat",
		Severity:          severity,
		Confidence:        confidenceFromEvidence(1, dataConfidence.CoveragePct),
		AffectedScope:     affectedScope,
		EvidenceCount:     1,
		WhyItMatters:      whyForMetric("compounding_risk", "Compounding Risk", "flat"),
		Why:               &riskWhy,
		RecommendedAction: actionForMetric("compounding_risk"),
		Category:          CategoryDurability,
		ScopeEntity:       &ScopeEntityRef{ID: scopeID, DisplayName: entityName},
		// The score is shown with the coverage it stands on (never a bare score):
		// a score computed from fewer than all four inputs keeps its severity and
		// says how much it is based on.
		Coverage: row.Coverage,
	}, true
}

// SelectConstraint ports _select_constraint (services/home.py:953-963), over
// the deltas that state a move between two measured values. The highest percent
// wins; when no delta has a defined percent, the first rise from a measured 0
// is named. ok is false when no delta states a move: a constraint is a claim
// about a move, so there is none to name (CHAOS-9063; the Python original named
// "cycle_time" with a placeholder delta of 0).
func SelectConstraint(deltas []MetricDelta) (MetricDelta, bool) {
	withPercent := make([]MetricDelta, 0, len(deltas))
	for _, delta := range deltas {
		if _, ok := delta.Percent(); ok {
			withPercent = append(withPercent, delta)
		}
	}
	if len(withPercent) > 0 {
		sort.SliceStable(withPercent, func(i, j int) bool { return *withPercent[i].DeltaPct < *withPercent[j].DeltaPct })
		return withPercent[len(withPercent)-1], true
	}
	for _, delta := range deltas {
		if delta.FromZero() {
			return delta, true
		}
	}
	return MetricDelta{}, false
}

// tiles ports the fixed tiles map (services/home.py:1187-1208), built
// fresh per call so no caller can mutate a shared value.
// tiles is home.py's tiles dict, in the order Python builds it.
func tiles() pyjson.OrderedMap[Tile] {
	return pyjson.OrderedMapOf(
		pyjson.KeyValue[Tile]{Key: "understand", Value: Tile{Title: "Understand", Subtitle: "Flow stages", Link: "/explore?view=understand"}},
		pyjson.KeyValue[Tile]{Key: "measure", Value: Tile{Title: "Measure", Subtitle: "Coverage & freshness", Link: "/explore?view=measure"}},
		pyjson.KeyValue[Tile]{Key: "align", Value: Tile{Title: "Align", Subtitle: "Investment mix", Link: "/investment"}},
		pyjson.KeyValue[Tile]{Key: "execute", Value: Tile{Title: "Execute", Subtitle: "Top opportunities", Link: "/opportunities"}},
	)
}

func absFloat(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}
