package jobruntime

import (
	"errors"
	"slices"
	"strings"
	"time"
)

// InvestmentRepoAttributionSource is the closed partition CHAOS-5458 reports
// for every component investment.materialize's native executor processes in
// one run: how (or whether) that component's repository was resolved. Own,
// Ancestor and Children are the CHAOS-5359/5459 own-signal and hierarchy-
// cascade tiers; Unassigned is whatever is left once those three are
// exhausted. (The CHAOS-5460 team-ownership "team" source was removed by
// CHAOS-12949: a team's repositories are never a unit's repository.) Mirrors
// investment.RepoAttributionSource's own string constants as a distinct type
// here since jobruntime must not import the investment package.
type InvestmentRepoAttributionSource string

const (
	InvestmentRepoAttributionSourceOwn        InvestmentRepoAttributionSource = "own"
	InvestmentRepoAttributionSourceAncestor   InvestmentRepoAttributionSource = "ancestor"
	InvestmentRepoAttributionSourceChildren   InvestmentRepoAttributionSource = "children"
	InvestmentRepoAttributionSourceUnassigned InvestmentRepoAttributionSource = "unassigned"
)

func investmentRepoAttributionSources() []InvestmentRepoAttributionSource {
	return []InvestmentRepoAttributionSource{
		InvestmentRepoAttributionSourceOwn,
		InvestmentRepoAttributionSourceAncestor,
		InvestmentRepoAttributionSourceChildren,
		InvestmentRepoAttributionSourceUnassigned,
	}
}

// InvestmentShadowPhase is what one shadow categorization phase of
// investment.materialize reports (CHAOS-8869): the phase asks a second
// backend for the same bundles after the served writes and stores the answers
// in shadow tables only. Every label below is a member of a closed set; there
// is no org id, no work unit id and no free text. Mirrors the investment
// package's own constants as plain strings, since jobruntime must not import
// that package; investment's tests pin the two sets against each other.
type InvestmentShadowPhase struct {
	// Model is the requested model id. One outside
	// investmentShadowModels is counted under investmentShadowModelOther.
	Model string
	// StopReason is one of InvestmentShadowStopReasons.
	StopReason string
	// AttemptsByState counts HTTP attempts by one of
	// InvestmentShadowAttemptStates.
	AttemptsByState    map[string]int
	AttemptLatencies   []time.Duration
	PanicsRecovered    int
	AttemptWriteErrors int
	AttemptRowsDropped int
}

const (
	investmentShadowRole       = "shadow"
	investmentShadowProvider   = "typesafe"
	investmentShadowModelOther = "other"
	// investmentShadowStopCancelled is the stop reason of a run whose context
	// was cancelled inside the phase: that request is retried and one of its
	// claims is spent, so it has a counter of its own.
	investmentShadowStopCancelled = "cancelled"
)

// investmentShadowModels is the closed set of model label values.
var investmentShadowModels = []string{"jev-1.13.0", investmentShadowModelOther}

// InvestmentShadowStopReasons is the closed set of stop reasons of a shadow
// phase, in render order.
func InvestmentShadowStopReasons() []string {
	return []string{"done", "budget", "cap", "deterministic_failure", investmentShadowStopCancelled, "table_missing", "store_error", "panic"}
}

// InvestmentShadowAttemptStates is the closed set of the state label of an
// attempt, in render order: the nine decision states for the last attempt of
// a classification, and "retried" for an attempt that was followed by a retry.
func InvestmentShadowAttemptStates() []string {
	return []string{
		"ok", "zero_support", "question_refused", "answer_missing", "answer_invalid",
		"evidence_none", "evidence_unanswered", "request_failed", "adapter_defect", "retried",
	}
}

// InvestmentShadowMetricNames is every metric name of the shadow phase, in
// render order. writeInvestmentShadowPhase renders exactly these.
func InvestmentShadowMetricNames() []string {
	return []string{
		investmentShadowAttemptsMetric, investmentShadowAttemptLatencyMetric, investmentShadowStopsMetric,
		investmentShadowCancelledRunsMetric, investmentShadowPanicsMetric,
		investmentShadowAttemptWriteErrorsMetric, investmentShadowAttemptRowsDroppedMetric,
	}
}

const (
	investmentShadowAttemptsMetric           = "dev_health_investment_shadow_attempts_total"
	investmentShadowAttemptLatencyMetric     = "dev_health_investment_shadow_attempt_latency_seconds"
	investmentShadowStopsMetric              = "dev_health_investment_shadow_phase_stops_total"
	investmentShadowCancelledRunsMetric      = "dev_health_investment_shadow_phase_cancelled_runs_total"
	investmentShadowPanicsMetric             = "dev_health_investment_shadow_panics_recovered_total"
	investmentShadowAttemptWriteErrorsMetric = "dev_health_investment_shadow_attempt_write_errors_total"
	investmentShadowAttemptRowsDroppedMetric = "dev_health_investment_shadow_attempt_rows_dropped_total"
)

// investmentShadowLatencyBuckets fits one HTTP attempt: about 0.1 s for a
// normal answer, up to the 60 s client timeout.
var investmentShadowLatencyBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120}

type investmentShadowAttemptLabels struct {
	model string
	state string
}

// InvestmentServedRun is what one served decision run of investment.materialize
// reports (CHAOS-8914): with LLM_PROVIDER=typesafe the decision backend writes
// the categorization that users see, and these counts are its outcomes. Every
// label is a member of a closed set; no org id, no work unit id, no free text.
// Mirrors the investment package's own outcome set as plain strings, since
// jobruntime must not import that package; investment's tests pin the two
// sets against each other.
type InvestmentServedRun struct {
	// Model is the requested model id. One outside investmentShadowModels is
	// counted under investmentShadowModelOther.
	Model string
	// Outcomes counts classifications by one of InvestmentServedOutcomes.
	Outcomes map[string]int
}

// InvestmentServedOutcomes is the closed set of outcomes of one served
// decision classification, in render order: the three states that write a
// row from the model's answer, an unusable answer, an adapter defect, a
// failed request by class (the unit then keeps its last row), and a unit whose
// run context ended before it had an answer (cancelled). Every unit the served
// backend is asked for is in exactly one of them.
func InvestmentServedOutcomes() []string {
	return []string{
		"ok", "zero_support", "evidence_none", "invalid_answer", "adapter_defect",
		"timeout", "refused", "server_error", "rate_limited", "rejected", "transport_other", "budget_accounting", "budget_settle_failed", "cancelled",
	}
}

// Errors of ObserveInvestmentServedRun: a caller logs which one, never the run.
var (
	ErrInvestmentServedOutcomeNotRegistered = errors.New("investment served outcome is not registered")
	ErrInvestmentServedCountNegative        = errors.New("investment served outcome count cannot be negative")
)

// InvestmentServedMetricNames is every metric name of the served decision
// mode, in render order. writeInvestmentServedRun renders exactly these.
func InvestmentServedMetricNames() []string {
	return []string{investmentServedOutcomesMetric}
}

const investmentServedOutcomesMetric = "dev_health_investment_served_outcomes_total"

type investmentServedOutcomeLabels struct {
	model   string
	outcome string
}

// ObserveInvestmentRepoAttribution records, per investment.materialize run,
// how many components resolved a repository from each source in the closed
// InvestmentRepoAttributionSource vocabulary (CHAOS-5458). count must be >= 0
// and is called for every registered source on every run, even 0, so a
// source that stops firing is visible as an explicit zero rather than a
// series that silently disappears -- same discipline as
// ObserveTeamRepoOwnershipDerivationResolutionArm.
func (collector *MetricsCollector) ObserveInvestmentRepoAttribution(source InvestmentRepoAttributionSource, count int) error {
	if !slices.Contains(investmentRepoAttributionSources(), source) {
		return errors.New("investment repo attribution source is not registered")
	}
	if count < 0 {
		return errors.New("investment repo attribution count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.investmentRepoAttribution[source] += uint64(count)
	return nil
}

// ObserveInvestmentShadowPhase records one shadow categorization phase
// (CHAOS-8869). It refuses, and records nothing, when a label is outside its
// closed set or a count is negative: a partly recorded phase would read as a
// smaller one.
func (collector *MetricsCollector) ObserveInvestmentShadowPhase(phase InvestmentShadowPhase) error {
	if !slices.Contains(InvestmentShadowStopReasons(), phase.StopReason) {
		return errors.New("investment shadow stop reason is not registered")
	}
	for state, count := range phase.AttemptsByState {
		if !slices.Contains(InvestmentShadowAttemptStates(), state) {
			return errors.New("investment shadow attempt state is not registered")
		}
		if count < 0 {
			return errors.New("investment shadow attempt count cannot be negative")
		}
	}
	if phase.PanicsRecovered < 0 || phase.AttemptWriteErrors < 0 || phase.AttemptRowsDropped < 0 {
		return errors.New("investment shadow count cannot be negative")
	}
	for _, latency := range phase.AttemptLatencies {
		if latency < 0 {
			return errors.New("investment shadow attempt latency cannot be negative")
		}
	}
	model := phase.Model
	if !slices.Contains(investmentShadowModels, model) {
		model = investmentShadowModelOther
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.investmentShadowStops[phase.StopReason]++
	if phase.StopReason == investmentShadowStopCancelled {
		collector.investmentShadowCancelledRuns++
	}
	for state, count := range phase.AttemptsByState {
		collector.investmentShadowAttempts[investmentShadowAttemptLabels{model: model, state: state}] += uint64(count)
	}
	for _, latency := range phase.AttemptLatencies {
		collector.investmentShadowAttemptLatency.observe(latency.Seconds())
	}
	collector.investmentShadowPanicsRecovered += uint64(phase.PanicsRecovered)
	collector.investmentShadowAttemptWriteErrors += uint64(phase.AttemptWriteErrors)
	collector.investmentShadowAttemptRowsDropped += uint64(phase.AttemptRowsDropped)
	return nil
}

// ObserveInvestmentServedRun records the outcomes of one served decision run
// (CHAOS-8914). It refuses, and records nothing, when an outcome is outside its
// closed set or a count is negative.
func (collector *MetricsCollector) ObserveInvestmentServedRun(run InvestmentServedRun) error {
	for outcome, count := range run.Outcomes {
		if !slices.Contains(InvestmentServedOutcomes(), outcome) {
			return ErrInvestmentServedOutcomeNotRegistered
		}
		if count < 0 {
			return ErrInvestmentServedCountNegative
		}
	}
	model := run.Model
	if !slices.Contains(investmentShadowModels, model) {
		model = investmentShadowModelOther
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	for outcome, count := range run.Outcomes {
		collector.investmentServedOutcomes[investmentServedOutcomeLabels{model: model, outcome: outcome}] += uint64(count)
	}
	return nil
}

// writeInvestmentRepoAttribution renders CHAOS-5458's per-source counter: how
// many components one investment.materialize run resolved a repository for
// via own-signal edges/churn, the CHAOS-5359/5459 hierarchy cascade
// (ancestor/children), or none of the above (unassigned). The CHAOS-5460 team
// source was removed by CHAOS-12949. Every source is emitted on every run, including
// zero, so a source that stops firing reads as an explicit zero rather than a
// missing series -- same discipline as writeTeamRepoOwnershipDerivation, and
// the exact lesson that function's own doc comment names: a metric that is
// only ever incremented and never rendered here is recorded and never
// exported.
func (collector *MetricsCollector) writeInvestmentRepoAttribution(output *strings.Builder) {
	writeMetadata(output, "dev_health_investment_repo_attribution_total", "Components investment.materialize's native executor resolved a repository for in one run, by source: own (own-edges or PR/commit churn), ancestor/children (CHAOS-5359/5459 issue-hierarchy cascade), or unassigned (CHAOS-5458).", "counter")
	for _, source := range investmentRepoAttributionSources() {
		writeUintSample(output, "dev_health_investment_repo_attribution_total",
			[]metricLabel{{"source", string(source)}}, collector.investmentRepoAttribution[source])
	}
}

// writeInvestmentShadowPhase renders the counters of the shadow categorization
// phase (CHAOS-8869). Every series of every closed label set is emitted on
// every scrape, zero included: with the phase off (the default) each one reads
// as an explicit zero, not as a missing series.
func (collector *MetricsCollector) writeInvestmentShadowPhase(output *strings.Builder) {
	writeMetadata(output, investmentShadowAttemptsMetric, "HTTP attempts of the investment shadow categorization phase, by role, provider, requested model and state: the decision state for the last attempt of a classification, retried for an attempt that was followed by a retry (CHAOS-8869).", "counter")
	for _, model := range investmentShadowModels {
		for _, state := range InvestmentShadowAttemptStates() {
			writeUintSample(output, investmentShadowAttemptsMetric,
				[]metricLabel{{"role", investmentShadowRole}, {"provider", investmentShadowProvider}, {"model", model}, {"state", state}},
				collector.investmentShadowAttempts[investmentShadowAttemptLabels{model: model, state: state}])
		}
	}
	writeMetadata(output, investmentShadowAttemptLatencyMetric, "Request time of one HTTP attempt of the investment shadow categorization phase, by role; the wait before a retry is not in it.", "histogram")
	writeHistogram(output, investmentShadowAttemptLatencyMetric,
		[]metricLabel{{"role", investmentShadowRole}}, collector.investmentShadowAttemptLatency)
	writeMetadata(output, investmentShadowStopsMetric, "Investment shadow categorization phases that ended, by reason: done, budget (the time budget ended first), cap (the spend cap of the run), deterministic_failure (a rejected key or an unknown model), cancelled (the run context was cancelled inside the phase), table_missing (a shadow migration is not applied), store_error, panic.", "counter")
	for _, reason := range InvestmentShadowStopReasons() {
		writeUintSample(output, investmentShadowStopsMetric,
			[]metricLabel{{"reason", reason}}, collector.investmentShadowStops[reason])
	}
	writeMetadata(output, investmentShadowCancelledRunsMetric, "investment.materialize runs whose context was cancelled inside the shadow phase: the request is retried and one of its claims is spent.", "counter")
	writeUintSample(output, investmentShadowCancelledRunsMetric, nil, collector.investmentShadowCancelledRuns)
	writeMetadata(output, investmentShadowPanicsMetric, "Panics recovered inside the investment shadow categorization phase; each one ended one work unit as adapter_defect, or the phase.", "counter")
	writeUintSample(output, investmentShadowPanicsMetric, nil, collector.investmentShadowPanicsRecovered)
	writeMetadata(output, investmentShadowAttemptWriteErrorsMetric, "Failed batch inserts of llm_categorization_attempts rows by the investment shadow phase; the rows of that run are lost.", "counter")
	writeUintSample(output, investmentShadowAttemptWriteErrorsMetric, nil, collector.investmentShadowAttemptWriteErrors)
	writeMetadata(output, investmentShadowAttemptRowsDroppedMetric, "llm_categorization_attempts rows the investment shadow phase did not write because the buffer of the run was at its row cap.", "counter")
	writeUintSample(output, investmentShadowAttemptRowsDroppedMetric, nil, collector.investmentShadowAttemptRowsDropped)
}

// writeInvestmentServedRun renders the outcome counter of the served decision
// mode, every series pre-seeded at zero: with LLM_PROVIDER not typesafe (the
// default) every series reads 0.
func (collector *MetricsCollector) writeInvestmentServedRun(output *strings.Builder) {
	writeMetadata(output, investmentServedOutcomesMetric, "Classifications of the served decision mode of investment.materialize (LLM_PROVIDER=typesafe), by provider, requested model and outcome: ok, zero_support and evidence_none write a row from the model's answer; invalid_answer and adapter_defect write the invalid_llm_output prior row; timeout, refused, server_error, rate_limited, rejected, transport_other, budget_accounting (the budget guard refused the call before it was sent: nothing was sent) and budget_settle_failed (the call was sent and answered, and its accounting could not be settled) are failed requests, and the unit keeps its last row (rejected ends the run); cancelled: the run context ended before the unit had an answer (CHAOS-8914).", "counter")
	for _, model := range investmentShadowModels {
		for _, outcome := range InvestmentServedOutcomes() {
			writeUintSample(output, investmentServedOutcomesMetric,
				[]metricLabel{{"provider", investmentShadowProvider}, {"model", model}, {"outcome", outcome}},
				collector.investmentServedOutcomes[investmentServedOutcomeLabels{model: model, outcome: outcome}])
		}
	}
}
