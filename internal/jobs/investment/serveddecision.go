package investment

// serveddecision.go is the SERVED mode of the decision backend (TypeSafe Jev)
// in investment.materialize (CHAOS-8874, parent CHAOS-8865). When the provider
// selection of the run resolves to the decision kind (LLM_PROVIDER=typesafe,
// or a scope that asks for it), the categorization call of the run is one
// decision.Completer.Classify in place of the generative
// categorize.CategorizeTextBundle; everything before it (the gates, the
// skip-existing read) and after it (the theme roll-up, the three writes) is
// the one served path. There is no setting of its own: setting the provider
// back is the rollback. The shadow phase does not run in such a run.
//
// Architecture: the retired docs archive (architecture/investment-decision-adapter.md.)
//
// What a served decision row is, by state (all ruled by chris, 2026-10-07):
//
//   - ok: the validated mix, its one cited quote, status ok.
//   - zero_support: the top raw key at 1.0, no quote, servedLowQualityStatus,
//     evidence quality capped at servedLowQualityCap. No generative fallback.
//   - evidence_none: the mix of the levels, no quote, the same status and cap.
//   - a refused, missing or invalid answer, a missing evidence answer, an
//     adapter defect: the invalid_llm_output row of the generative path.
//   - request_failed that can pass later (a timeout, a rate limit, a server
//     error): no row is written, so the unit's last row stays its latest row
//     and the next run asks again (ruled: option A). A deterministic failure
//     (rejected key, unknown model) ends the run, like the generative path.
//
// The stamp of every row is decision.Identity.Stamp, so no decision row can
// match a generative skip-existing key. The run's llm_token_usage row names
// the decision provider and model: the org spend reader groups by them.
//
// No log line and no column holds prompt, response or source text beyond the
// cited quote, which is a span of the org's own source text.

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/jobs/investment/categorize"
	"github.com/full-chaos/dev-health-ops/internal/jobs/investment/categorize/decision"
	"github.com/full-chaos/dev-health-ops/internal/jobs/investment/chquery"
	"github.com/full-chaos/dev-health-ops/internal/jobs/investment/chwrite"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/units"
	"github.com/full-chaos/dev-health-ops/internal/llmorgsettings"
)

const (
	// servedLowQualityCap is the evidence-quality cap of a served row that has
	// a mix and no validated evidence quote. It is the cap of an
	// invalid_llm_output row.
	servedLowQualityCap = 0.3
	// servedTopRawKeyCode marks a zero_support row in its audit column.
	servedTopRawKeyCode = chquery.ServedTopRawKeyCode
	// servedLevelMixCode marks an evidence_none row in its audit column.
	servedLevelMixCode = chquery.ServedLevelMixCode
	// servedLogLimit bounds the per-unit WARN and ERROR lines of one run.
	servedLogLimit = 5
	// servedNoSpendCap is the limit of the ledger of a served run. The served
	// path has no spend cap (the generative path has none); the ledger is kept
	// because the transport bills through it.
	servedNoSpendCap = math.MaxInt64 / 4
)

// servedLowQualityStatus is the status of a served zero_support or
// evidence_none row (ruled): the existing invalid_llm_output, with its 0.3
// cap. Such a row is the terminal answer for its (input hash, stamp):
// skip-existing reuses it (CHAOS-9147), so the unit is asked again only when
// its evidence, the rubric stamp or the model changed.
const servedLowQualityStatus = categorize.StatusInvalidLLMOutput

// Outcomes of one served classification (CHAOS-8914): a closed set, a metric
// label and the failure class of a failed request.
const (
	servedOutcomeOK             = "ok"
	servedOutcomeZeroSupport    = "zero_support"
	servedOutcomeEvidenceNone   = "evidence_none"
	servedOutcomeInvalidAnswer  = "invalid_answer"
	servedOutcomeAdapterDefect  = "adapter_defect"
	servedOutcomeTimeout        = "timeout"
	servedOutcomeRefused        = "refused"
	servedOutcomeServerError    = "server_error"
	servedOutcomeRateLimited    = "rate_limited"
	servedOutcomeRejected       = "rejected"
	servedOutcomeTransportOther = "transport_other"
	// servedOutcomeBudgetAccounting: the budget guard refused the call before it
	// was sent; nothing was sent.
	servedOutcomeBudgetAccounting = "budget_accounting"
	// servedOutcomeBudgetSettleFailed: the call was sent and answered; its
	// accounting could not be settled.
	servedOutcomeBudgetSettleFailed = "budget_settle_failed"
	// servedOutcomeCancelled: the run context ended (a lost lease, a soft-stop
	// expiry, the run's own deterministic stop) before the unit had an answer.
	// The unit has no row from this run.
	servedOutcomeCancelled = "cancelled"
)

// servedOutcomes is the closed set, in the collector's render order.
func servedOutcomes() []string {
	return []string{
		servedOutcomeOK, servedOutcomeZeroSupport, servedOutcomeEvidenceNone, servedOutcomeInvalidAnswer,
		servedOutcomeAdapterDefect, servedOutcomeTimeout, servedOutcomeRefused, servedOutcomeServerError,
		servedOutcomeRateLimited, servedOutcomeRejected, servedOutcomeTransportOther, servedOutcomeBudgetAccounting,
		servedOutcomeBudgetSettleFailed, servedOutcomeCancelled,
	}
}

// servedOutcomeOf is the outcome of a classification with its bounded state.
// A failed request is named by the class of its LAST HTTP attempt (the one
// that decided it); a request_failed state with a response (a body that is not
// JSON, a model outside the prefix rule) is an unusable answer.
func servedOutcomeOf(state string, exchange *shadowExchange) string {
	switch state {
	case decision.StateOK:
		return servedOutcomeOK
	case decision.StateZeroSupport:
		return servedOutcomeZeroSupport
	case decision.StateEvidenceNone:
		return servedOutcomeEvidenceNone
	case decision.StateAdapterDefect:
		return servedOutcomeAdapterDefect
	case decision.StateRequestFailed:
	default:
		return servedOutcomeInvalidAnswer
	}
	last := ""
	if exchange != nil && len(exchange.attempts) > 0 {
		last = exchange.attempts[len(exchange.attempts)-1].Class
	}
	switch categorize.SystemOneClass(last) {
	case "":
		if exchange != nil && exchange.settleFailed {
			return servedOutcomeBudgetSettleFailed
		}
		if exchange != nil && len(exchange.attempts) > 0 {
			return servedOutcomeInvalidAnswer
		}
		if exchange != nil && exchange.accountingRefused {
			return servedOutcomeBudgetAccounting
		}
		return servedOutcomeTransportOther
	case categorize.SystemOneClassTimeout:
		return servedOutcomeTimeout
	case categorize.SystemOneClassRefused:
		return servedOutcomeRefused
	case categorize.SystemOneClassServer:
		return servedOutcomeServerError
	case categorize.SystemOneClassRateLimit:
		return servedOutcomeRateLimited
	case categorize.SystemOneClassAuth, categorize.SystemOneClassModelNotFound:
		return servedOutcomeRejected
	default:
		return servedOutcomeTransportOther
	}
}

// servedSentCalls is 1 when an attempt of the classification left this host,
// else 0: a refused connection sent nothing, so it is no call in the run's
// usage row.
func servedSentCalls(exchange *shadowExchange) int {
	if exchange == nil {
		return 0
	}
	for _, attempt := range exchange.attempts {
		if attempt.Class != string(categorize.SystemOneClassRefused) {
			return 1
		}
	}
	return 0
}

// ServedObserver receives the outcome counts of one served decision run. A
// narrow interface, same pattern as ShadowObserver.
type ServedObserver interface {
	ObserveServedRun(model string, outcomes map[string]int)
}

// CollectorServedObserver adapts the metrics collector to ServedObserver. A run
// the collector refuses is lost from the metric, so it says so in one WARN
// line: the reason is a closed code, never a label value.
type CollectorServedObserver struct {
	Collector *jobruntime.MetricsCollector
	Logger    *slog.Logger
}

func (observer CollectorServedObserver) ObserveServedRun(model string, outcomes map[string]int) {
	if observer.Collector == nil {
		return
	}
	err := observer.Collector.ObserveInvestmentServedRun(jobruntime.InvestmentServedRun{Model: model, Outcomes: outcomes})
	if err == nil {
		return
	}
	logger := observer.Logger
	if logger == nil {
		logger = slog.Default()
	}
	reason := "other"
	switch {
	case errors.Is(err, jobruntime.ErrInvestmentServedOutcomeNotRegistered):
		reason = "outcome_not_registered"
	case errors.Is(err, jobruntime.ErrInvestmentServedCountNegative):
		reason = "negative_count"
	}
	logger.Warn("investment served outcome counts were not recorded", slog.String("reason", reason))
}

// servedClassifier is the decision completer as the served mode uses it.
type servedClassifier interface {
	Classify(ctx context.Context, bundle units.TextBundle) (decision.Classification, error)
	LevelMix(levels map[string]int) (map[string]float64, bool)
}

// ServedDecision is the served decision backend of one Execute: built once,
// used by one Materializer.Run, then closed.
type ServedDecision struct {
	// byo marks the backend of an org's own model (newBYOSystemOne); jev is false.
	byo bool
	// endpointType and gatewayID name the clef endpoint of the backend, derived
	// from the validated base_url at construction; empty for any other backend.
	// They are recorded on the attempt rows and never change a request.
	endpointType string
	gatewayID    string
	// backend prices the attempt rows by the backend that served them.
	backend    attemptBackend
	classifier servedClassifier
	// identity and stamp are fixed at construction from configured values only,
	// never from a response field.
	identity decision.Identity
	stamp    string
	logger   *slog.Logger
	closer   func() error
	ledger   *shadowLedger
	attempts *chwrite.AttemptBuffer

	mu sync.Mutex
	// lowQuality and keptLastRow are keyed by the component index of the run.
	lowQuality  map[int]struct{}
	keptLastRow map[int]struct{}
	states      map[string]int
	outcomes    map[string]int
	observer    ServedObserver
	attemptRows int
	warnLogs    int
	defectLogs  int
	panics      int
	// skippedTerminal counts the units this run did not ask because their last
	// row is a terminal low-quality answer (CHAOS-9147).
	skippedTerminal int
}

// NewServedDecision builds the backend over a TypeSafe client. It fails when
// the embedded rubric does not have its pinned digest.
func NewServedDecision(client *categorize.TypeSafeClient, logger *slog.Logger) (*ServedDecision, error) {
	if client == nil {
		return nil, ErrUnavailable
	}
	return newServedDecision(client, logger)
}

func newServedDecision(sender systemOneSender, logger *slog.Logger) (*ServedDecision, error) {
	return newServedDecisionFor(sender, logger, "")
}

// newServedDecisionFor is newServedDecision for a backend with its own provider
// name in the identity; "" is jev.
func newServedDecisionFor(sender systemOneSender, logger *slog.Logger, provider string) (*ServedDecision, error) {
	if sender == nil || logger == nil {
		return nil, ErrUnavailable
	}
	completer, err := decision.NewCompleterForProvider(shadowTransport{sender: sender}, sender.Model(), provider)
	if err != nil {
		return nil, err
	}
	identity := completer.Identity()
	return &ServedDecision{
		classifier: completer, identity: identity, stamp: shadowConfigStamp(identity),
		logger: logger, closer: sender.Close,
		ledger: &shadowLedger{limit: servedNoSpendCap}, attempts: chwrite.NewAttemptBuffer(0),
		lowQuality: map[int]struct{}{}, keptLastRow: map[int]struct{}{}, states: map[string]int{}, outcomes: map[string]int{},
	}, nil
}

// SetObserver wires the optional metrics sink. Nil is tolerated.
func (served *ServedDecision) SetObserver(observer ServedObserver) {
	if served != nil {
		served.observer = observer
	}
}

// Stamp is the model-version stamp of the rows of this run.
func (served *ServedDecision) Stamp() string { return served.stamp }

// Identity is the provider and model of the run's llm_token_usage row.
func (served *ServedDecision) Identity() (provider, model string) {
	return served.identity.Provider, served.identity.Model
}

// CredentialSource is the credential_source of the run's llm_token_usage row:
// org for the backend of an org's own model, platform for jev.
func (served *ServedDecision) CredentialSource() string {
	if served.byo {
		return chwrite.CredentialSourceOrg
	}
	return chwrite.CredentialSourcePlatform
}

// Close releases the client of the backend.
func (served *ServedDecision) Close() error {
	if served == nil || served.closer == nil {
		return nil
	}
	return served.closer()
}

// servedFailure is the error of a request that gave no usable response. Its
// text holds the failure class only, which is one of a closed set.
type servedFailure struct {
	class         string
	deterministic bool
	// code is a member of the closed refusal set (llmorgsettings), or empty.
	code         string
	calls        int
	inputTokens  int
	outputTokens int
}

func (failure *servedFailure) Error() string {
	if failure.code != "" {
		return "investment served decision: the request failed (" + failure.class + ": " + failure.code + ")"
	}
	return "investment served decision: the request failed (" + failure.class + ")"
}

// unreportedModel reports an answer of an org's own model that names no model.
// The org's provider reports none on every request, so the run stops.
func (served *ServedDecision) unreportedModel(classification decision.Classification) bool {
	if !served.byo || classification.ModelReturned != "" {
		return false
	}
	for _, code := range classification.Errors {
		if strings.HasPrefix(code, "request_failed:model_mismatch") {
			return true
		}
	}
	return false
}

// llmFailureOf is the class of a categorization error and whether it recurs on
// every request. A served decision failure carries both; every other error is
// classified by the generative path's own two functions.
func llmFailureOf(err error) (class string, deterministic bool) {
	var failure *servedFailure
	if errors.As(err, &failure) {
		return failure.class, failure.deterministic
	}
	return categorize.FailureClass(err), categorize.IsDeterministicFailure(err)
}

// categorize is the served categorization of one unit: one request, no repair,
// no second backend. It returns the outcome of the unit, or an error when the
// unit has none (a failed request, a cancelled context).
func (served *ServedDecision) categorize(ctx context.Context, cfg Config, entry preprocessed) (categorize.CategorizationOutcome, error) {
	unit := shadowUnit{workUnitID: entry.result.Investment.WorkUnitID, bundle: entry.result.Bundle}
	// The worker pool can still hand over a unit after the run stopped (its
	// producer's select picks at random between two ready cases): that unit is
	// never sent, so it is not asked and has no outcome count.
	if err := ctx.Err(); err != nil {
		return categorize.CategorizationOutcome{}, err
	}
	result := served.classifyOne(ctx, unit)
	if result.err != nil {
		// A cancelled or expired context (the only error Classify returns for a
		// completer that NewCompleter built). The unit was asked, so it has its
		// one outcome count.
		served.mu.Lock()
		served.outcomes[servedOutcomeCancelled]++
		served.mu.Unlock()
		return categorize.CategorizationOutcome{}, result.err
	}
	classification := result.classification
	state := shadowState(classification.State)
	modelReturned := shadowModelID(classification.ModelReturned)
	rows := attemptRecords(cfg, chwrite.RoleServed, served.backend, served.identity, served.stamp, unit.workUnitID, result.exchange, state, modelReturned)
	for _, row := range rows {
		row.EndpointType, row.GatewayID = shadowEndpointType(served.endpointType), shadowGatewayID(served.gatewayID)
		served.attempts.Add(row)
	}

	label := servedOutcomeOf(state, result.exchange)
	served.mu.Lock()
	served.states[state]++
	served.outcomes[label]++
	served.attemptRows += len(rows)
	if result.panicked {
		served.panics++
	}
	served.mu.Unlock()

	if state == decision.StateRequestFailed {
		failure := &servedFailure{
			class: label, deterministic: classification.Stop,
			calls: servedSentCalls(result.exchange), inputTokens: classification.InputTokens, outputTokens: classification.OutputTokens,
		}
		if served.unreportedModel(classification) {
			failure.deterministic, failure.code = true, llmorgsettings.CodeCategorizeBYOModelUnreported
		}
		if !failure.deterministic {
			served.mu.Lock()
			served.keptLastRow[entry.index] = struct{}{}
			served.mu.Unlock()
		}
		served.logFailure(ctx, cfg, unit.workUnitID, failure)
		return categorize.CategorizationOutcome{}, failure
	}

	outcome, lowQuality := served.outcomeFor(classification, state)
	outcome.LLMCalls, outcome.InputTokens, outcome.OutputTokens = classification.LLMCalls, classification.InputTokens, classification.OutputTokens
	outcome.LLMModel = modelReturned
	if lowQuality {
		served.mu.Lock()
		served.lowQuality[entry.index] = struct{}{}
		served.mu.Unlock()
	}
	if state == decision.StateAdapterDefect {
		served.logDefect(ctx, cfg, unit.workUnitID, result.panicked)
	}
	return outcome, nil
}

// classifyOne runs one classification with its own recover: a panic in the
// adapter ends that unit as adapter_defect and never reaches the worker
// process.
func (served *ServedDecision) classifyOne(ctx context.Context, unit shadowUnit) (result shadowResult) {
	exchange := &shadowExchange{ledger: served.ledger}
	defer func() {
		if recovered := recover(); recovered != nil {
			result = shadowResult{unit: unit, exchange: exchange, panicked: true, classification: decision.Classification{
				State: decision.StateAdapterDefect, Status: decision.StatusForState(decision.StateAdapterDefect),
				SufficiencyLevel: -1, Errors: []string{categorize.StatusInvalidLLMOutput, "decision_" + decision.StateAdapterDefect, "adapter_defect:panic"},
			}}
		}
	}()
	classification, err := served.classifier.Classify(categorize.WithLLMRole(withShadowExchange(ctx, exchange), categorize.LLMRoleServed), unit.bundle)
	return shadowResult{unit: unit, classification: classification, err: err, exchange: exchange}
}

// outcomeFor maps a classification that has a response to the outcome of its
// unit. lowQuality reports a row with a mix of the model and no validated
// evidence quote. Every code passes the bound of shadowsanitize.go.
func (served *ServedDecision) outcomeFor(classification decision.Classification, state string) (outcome categorize.CategorizationOutcome, lowQuality bool) {
	warnings := shadowCodes(classification.Warnings)
	switch state {
	case decision.StateOK:
		return categorize.CategorizationOutcome{
			Subcategories: classification.Subcategories, EvidenceQuotes: classification.EvidenceQuotes,
			Uncertainty: classification.Uncertainty, Status: categorize.StatusOK,
			Errors: []string{}, Warnings: warnings,
		}, false
	case decision.StateZeroSupport:
		if mix, ok := servedTopRawKeyMix(classification.TopRawKey); ok {
			return servedLowQualityOutcome(mix, state, servedTopRawKeyCode, warnings), true
		}
	case decision.StateEvidenceNone:
		if mix, ok := served.classifier.LevelMix(classification.Levels); ok {
			return servedLowQualityOutcome(mix, state, servedLevelMixCode, warnings), true
		}
	}
	// A refused, missing or invalid answer, a missing evidence answer, an
	// adapter defect, or a zero_support / evidence_none answer with nothing to
	// build a mix from: the invalid_llm_output row of the generative path.
	outcome = categorize.FallbackOutcome(categorize.StatusInvalidLLMOutput)
	outcome.Errors = shadowCodes(append([]string{categorize.StatusInvalidLLMOutput, "decision_" + state}, servedDetails(classification.Errors)...))
	outcome.Warnings = warnings
	return outcome, false
}

// servedDetails is the detail codes of a classification: its errors with the
// status and the "decision_<state>" entry, which the caller writes itself,
// taken off.
func servedDetails(errorCodes []string) []string {
	if len(errorCodes) <= 2 {
		return nil
	}
	return errorCodes[2:]
}

// servedLowQualityOutcome is the outcome of a served row with a mix of the
// model and no validated evidence quote.
func servedLowQualityOutcome(mix map[string]float64, state, code string, warnings []string) categorize.CategorizationOutcome {
	outcome := categorize.FallbackOutcome(servedLowQualityStatus)
	outcome.Subcategories = mix
	outcome.Errors = []string{servedLowQualityStatus, "decision_" + state, code}
	outcome.Warnings = warnings
	return outcome
}

// servedTopRawKeyMix is the mix of a zero_support row: the whole weight on the
// top raw key. ok is false when the key is not a canonical subcategory.
func servedTopRawKeyMix(key string) (map[string]float64, bool) {
	for _, canonical := range units.SortedSubcategories {
		if key == canonical {
			return categorize.EnsureFullSubcategoryVector(map[string]float64{key: 1}), true
		}
	}
	return nil, false
}

// isLowQuality reports a unit whose row gets the low-quality cap. Nil is
// tolerated: the generative path has no such unit.
func (served *ServedDecision) isLowQuality(index int) bool {
	if served == nil {
		return false
	}
	served.mu.Lock()
	defer served.mu.Unlock()
	_, ok := served.lowQuality[index]
	return ok
}

// keepsLastRow reports a unit that gets no investment row in this run. Nil is
// tolerated.
func (served *ServedDecision) keepsLastRow(index int) bool {
	if served == nil {
		return false
	}
	served.mu.Lock()
	defer served.mu.Unlock()
	_, ok := served.keptLastRow[index]
	return ok
}

func (served *ServedDecision) logFailure(ctx context.Context, cfg Config, workUnitID string, failure *servedFailure) {
	served.mu.Lock()
	served.warnLogs++
	quiet := served.warnLogs > servedLogLimit
	served.mu.Unlock()
	if quiet {
		return
	}
	served.logger.WarnContext(ctx, "investment served decision request failed",
		slog.String("org_id", cfg.OrgID), slog.String("run_id", cfg.RunID),
		slog.String("work_unit_id", workUnitID), slog.String("failure_class", failure.class),
		slog.Bool("deterministic", failure.deterministic),
		slog.Bool("run_stopped", failure.deterministic),
	)
}

func (served *ServedDecision) logDefect(ctx context.Context, cfg Config, workUnitID string, panicked bool) {
	served.mu.Lock()
	served.defectLogs++
	quiet := served.defectLogs > servedLogLimit
	served.mu.Unlock()
	if quiet {
		return
	}
	served.logger.ErrorContext(ctx, "investment served decision adapter defect",
		slog.String("org_id", cfg.OrgID), slog.String("run_id", cfg.RunID),
		slog.String("work_unit_id", workUnitID), slog.Bool("panic_recovered", panicked),
	)
}

// finish writes the attempt rows of the run in one insert and the run log
// line. It returns nothing: an attempt row that was not written must not fail
// a run. A cancelled run context writes nothing.
func (served *ServedDecision) finish(ctx context.Context, writer *chwrite.Writer, cfg Config) {
	written, dropped, failed := 0, served.attempts.Dropped(), false
	if ctx.Err() == nil {
		flushed := writer.FlushAttempts(ctx, cfg.OrgID, served.attempts)
		written, dropped, failed = flushed.Written, flushed.Dropped, flushed.Failed
		if flushed.Failed {
			served.logger.WarnContext(ctx, "investment served decision attempt rows were not written",
				shadowStoreErrorAttrs(cfg, "attempt_write", flushed.Err)...)
		}
	}
	served.mu.Lock()
	defer served.mu.Unlock()
	attrs := []any{
		slog.String("org_id", cfg.OrgID), slog.String("run_id", cfg.RunID),
		slog.String("provider", served.identity.Provider), slog.String("model", served.identity.Model),
	}
	for _, state := range shadowStates() {
		attrs = append(attrs, slog.Int("state_"+state, served.states[state]))
	}
	attrs = append(attrs,
		slog.Int("units_low_quality", len(served.lowQuality)),
		slog.Int("units_kept_last_row", len(served.keptLastRow)),
		slog.Int("units_skipped_terminal", served.skippedTerminal),
		slog.Int("attempts", served.attemptRows),
		slog.Float64("billed_cost_usd", float64(served.ledger.spent())/1e9),
		slog.String("rates_version", shadowRatesVersion),
		slog.Int("attempt_rows_written", written),
		slog.Int("attempt_rows_dropped", dropped),
		slog.Bool("attempt_write_failed", failed),
		slog.Int("panics_recovered", served.panics),
	)
	for _, outcome := range servedOutcomes() {
		attrs = append(attrs, slog.Int("outcome_"+outcome, served.outcomes[outcome]))
	}
	served.logger.InfoContext(ctx, "investment served decision complete", attrs...)
	if served.observer != nil {
		outcomes := make(map[string]int, len(served.outcomes))
		for outcome, count := range served.outcomes {
			outcomes[outcome] = count
		}
		served.observer.ObserveServedRun(served.identity.Model, outcomes)
	}
}

// servedDecisionProvider is the Provider of a materializer that the decision
// backend serves. It is never asked: Materializer.categorizeEntry calls the
// served backend when one is set. A call is a wiring defect and fails loudly,
// so no unit can be categorized by anything else in silence.
type servedDecisionProvider struct{}

var errServedDecisionProviderCalled = errors.New("investment: the decision backend serves this run; the generative provider must not be called")

func (servedDecisionProvider) Complete(context.Context, categorize.CompletionRequest) (categorize.CompletionResult, error) {
	return categorize.CompletionResult{}, errServedDecisionProviderCalled
}
func (servedDecisionProvider) Close() error  { return nil }
func (servedDecisionProvider) Model() string { return "" }

// SetServed attaches the served decision backend of this run. Nil (the
// default) means the generative provider serves the run.
func (m *Materializer) SetServed(served *ServedDecision) {
	if m == nil {
		return
	}
	m.served = served
	m.systemOne = nil
	if served != nil {
		m.systemOne = served
	}
}

// backend is the SystemOne backend of the run, or nil for the generative path.
// A typed-nil served field is never returned as a non-nil interface.
func (m *Materializer) backend() SystemOne {
	if m.systemOne != nil {
		return m.systemOne
	}
	if m.served != nil {
		return m.served
	}
	return nil
}

// keepsLastRow, isLowQuality and noteSkippedTerminal are nil-tolerant: the
// generative path has no SystemOne backend and no such unit.
func (m *Materializer) keepsLastRow(index int) bool {
	return m.backend() != nil && m.backend().keepsLastRow(index)
}

func (m *Materializer) isLowQuality(index int) bool {
	return m.backend() != nil && m.backend().isLowQuality(index)
}

func (m *Materializer) noteSkippedTerminal(count int) {
	if backend := m.backend(); backend != nil {
		backend.noteSkippedTerminal(count)
	}
}

// categorizeEntry is the one categorization call of the served path.
func (m *Materializer) categorizeEntry(ctx context.Context, cfg Config, entry preprocessed) (categorize.CategorizationOutcome, error) {
	if backend := m.backend(); backend != nil {
		return backend.categorize(ctx, cfg, entry)
	}
	if err := ctx.Err(); err != nil {
		return categorize.CategorizationOutcome{}, err
	}
	return categorize.CategorizeTextBundle(ctx, entry.result.Bundle, categorize.CategorizeOptions{
		Provider: m.provider, ProviderName: cfg.ProviderName, Model: cfg.Model, Telemetry: m.llmTelemetry,
	})
}

// modelVersion is the stamp of the rows of this run, and its skip-existing key.
func (m *Materializer) modelVersion(cfg Config) string {
	if backend := m.backend(); backend != nil {
		return backend.Stamp()
	}
	return categorize.EffectiveModelVersion(cfg.ProviderName, resolvedModelName(cfg))
}

// usageCredentialSource is the credential_source of the run's llm_token_usage row.
func (m *Materializer) usageCredentialSource() string {
	if backend := m.backend(); backend != nil {
		return backend.CredentialSource()
	}
	return chwrite.CredentialSourcePlatform
}

// usageIdentity is the provider and model of the run's llm_token_usage row.
func (m *Materializer) usageIdentity(cfg Config) (provider, model string) {
	if backend := m.backend(); backend != nil {
		return backend.Identity()
	}
	return cfg.ProviderName, resolvedModelName(cfg)
}

// finishServed writes the attempt rows and the run log line of a served
// decision run. It does nothing for a generative run.
func (m *Materializer) finishServed(ctx context.Context, cfg Config) {
	if backend := m.backend(); backend != nil {
		backend.finish(ctx, m.writer, cfg)
	}
}

// noteSkippedTerminal records the units skipped on a terminal low-quality row.
func (served *ServedDecision) noteSkippedTerminal(count int) {
	if served == nil {
		return
	}
	served.mu.Lock()
	served.skippedTerminal = count
	served.mu.Unlock()
}
