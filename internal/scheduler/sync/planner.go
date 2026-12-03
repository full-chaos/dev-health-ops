package sync

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providersync"
	"github.com/full-chaos/dev-health-ops/internal/workitemcontract"
)

const (
	SyncModeIncremental = "incremental"
	SyncModeFullResync  = "full_resync"
	SyncModeBackfill    = "backfill"

	// defaultInitialSyncDepthDays mirrors Python's
	// _DEFAULT_INITIAL_SYNC_DEPTH_DAYS (src/dev_health_ops/sync/planner.py).
	// Reconciled under CHAOS-3427: both sides are 30, and the resolution
	// order (dataset override > integration config > default, then the tier
	// backfill_days cap, then a floor of 1) matches resolve_initial_sync_depth
	// exactly. The heavy ratchet below caps the WINDOW, never this depth.
	defaultInitialSyncDepthDays = 30
	canonicalWorkItemsDataset   = "work-items"
	familyDatasetFlagPrefix     = "family_dataset_"

	// CHAOS-4078: the PR-social and TestOps alias families' canonical writer
	// identities. Unlike the work-item family above, folding these is
	// non-atomic (FamilyExecutionMode.FOLD_CONTRIBUTING on the Python side):
	// only the datasets an org actually enabled contribute a window and a
	// completion flag. See foldContributingFamilyUnit.
	canonicalPRSocialDataset = "prs"
	canonicalTestOpsDataset  = "cicd"

	// heavyCostClass is the registry cost class the incremental window ratchet
	// scopes to (CHAOS-3412 clause C2). Resolved from datasetSpecification, not
	// from a hardcoded key list, so a newly-registered HEAVY dataset inherits
	// the cap with no planner change.
	heavyCostClass = "heavy"

	// defaultIncrementalHeavyMaxWindowDays mirrors Python's
	// _DEFAULT_INCREMENTAL_HEAVY_MAX_WINDOW_DAYS (CHAOS-3412 clause C1).
	defaultIncrementalHeavyMaxWindowDays = 7
	incrementalHeavyMaxWindowDaysEnv     = "SYNC_INCREMENTAL_HEAVY_MAX_WINDOW_DAYS"

	// futureWatermarkRecoveryWindow mirrors Python's
	// _FUTURE_WATERMARK_RECOVERY_SECONDS (CHAOS-3412 clause C10(a)).
	futureWatermarkRecoveryWindow = time.Hour
)

// warnedCapClamps mirrors Python's _WARNED_CAP_CLAMPS: the clamp helper runs
// once per (source x heavy dataset), so an unguarded warning would bury the
// log under hundreds of identical lines on a large org. Both inputs are
// restart-loaded settings, so one line per distinct (cap, overlap) per process
// is the complete signal.
var warnedCapClamps sync.Map

// warnedEnvIntRejections dedupes warnUnparseableEnvInt on the same (key, raw)
// pair. incrementalHeavyMaxWindowDays runs once per (source x heavy dataset),
// so an unguarded warning would bury the log exactly as an unguarded cap-clamp
// warning would. The raw value is part of the key so a genuinely changed
// setting still warns.
var warnedEnvIntRejections sync.Map

// warnUnparseableEnvInt makes a REJECTED integer setting loud instead of
// silently falling back. It exists because Go's strconv and Python's int()
// accept different grammars, and every Go/Python settings divergence found so
// far surfaced as behaviour drift rather than as an error: Python accepts
// underscore digit separators (int("3_0") == 30) and non-ASCII decimal digits
// (int("٣٠") == 30), Go's Atoi rejects both. Porting those acceptances is an
// explicit non-goal (see boundedEnvInt), so a value only the Python worker
// understands has to announce itself here, naming the raw text and the value
// actually in force.
//
// Warn, never fail: refusing to plan on a bad settings string would recreate
// the do-nothing failure mode the CHAOS-3412 ratchet exists to kill.
func warnUnparseableEnvInt(key, raw string, fallback int) {
	type rejectionKey struct{ key, raw string }
	if _, warned := warnedEnvIntRejections.LoadOrStore(rejectionKey{key: key, raw: raw}, true); warned {
		return
	}
	slog.Default().Warn(
		"sync.settings.env_int_rejected",
		slog.String("setting", key),
		slog.String("raw_value", raw),
		slog.Int("value_in_force", fallback),
		slog.String("reason",
			"value is not a Go-parseable integer and was IGNORED. Python's int() "+
				"accepts underscore digit separators and non-ASCII decimal digits; "+
				"this worker deliberately does not. Write plain ASCII digits with an "+
				"optional leading sign (surrounding whitespace is fine)."),
	)
}

var (
	ErrInvalidPlan       = errors.New("invalid scheduled sync plan")
	ErrBackfillScheduled = errors.New("scheduled sync backfill is not supported")
)

// PlanSource is the secret-free source state consumed by the pure planner.
type PlanSource struct {
	ID         string
	ExternalID string
	Provider   string
	FullName   string
	// NonProjectJiraSource mirrors Python's _is_non_project_jira_source
	// (CHAOS-4582 defense-in-depth, ported per team-lead ruling on
	// CHAOS-4602: pre-existing bad-shape rows predate this ticket's own
	// source discovery and are read by the planner regardless of who wrote
	// them). Resolved by the materializer (loadPlanSources), which has the
	// DB access this check needs (a source's own metadata plus, in the
	// fallback case, its referencing config's sync_options) -- the pure
	// planner only ever reads this precomputed bool, never touches the DB
	// itself. Always false for a non-jira source.
	NonProjectJiraSource bool
}

// PlanDataset is the secret-free dataset state consumed by the pure planner.
type PlanDataset struct {
	Key              string
	InitialDepthDays *int
	// FullQuery is true when the dataset's own query is not bounded by the unit window (a Jira dataset with
	// fetch_all or a JQL override): it runs the same full query in every unit, so the planner plans it as
	// one window instead of repeating that query once per window.
	FullQuery bool
}

// WatermarkKey is the canonical incremental-watermark identity.
type WatermarkKey struct {
	SourceID string
	Dataset  string
}

// PlannerInput contains only already-authorized, enabled rows. Loading and
// locking those rows remains the PostgreSQL materializer's responsibility.
type PlannerInput struct {
	OrgID         string
	IntegrationID string
	Mode          string
	Now           time.Time
	Before        *time.Time
	// Since is required (alongside Before) only for BuildBackfillPlan --
	// BuildScheduledPlan never reads it. Mirrors SyncPlanRequest.since
	// (planner.py:186), the requested backfill range's lower bound.
	Since                *time.Time
	IntegrationDepthDays *int
	TierBackfillDaysCap  *int
	WatermarkOverlap     time.Duration
	Sources              []PlanSource
	Datasets             []PlanDataset
	Watermarks           map[WatermarkKey]time.Time
	// FailureStreaks is, per PlanSource.ID, the run of equal failures that
	// ended the source's newest work-items units (CHAOS-8802). A cause class
	// of "result too large" or "time limit" halves the next window; the
	// threshold slows the source down to one try a day. Nil or a missing key
	// plans exactly as before.
	FailureStreaks map[string]providersync.FailureStreak
	// TestOpsBudgetBlocked is, per PlanSource.ID, how many of the source's
	// newest GitHub tests/cicd units stopped at the run inventory page budget and
	// held the watermark (CHAOS-13827). Each one halves the next window of the
	// folded cicd unit. Nil or a missing key plans exactly as before.
	TestOpsBudgetBlocked map[string]int
	// TestOpsReplayEnds is, per PlanSource.ID, the window end of the folded cicd
	// unit that an earlier attempt of THIS occurrence already committed. It is
	// set only when the occurrence's domain graph exists (a replay after the
	// domain commit). The planner keeps that end when it is one the narrowing
	// could have produced from the same window, so a budget history that moved
	// or a read that failed on one attempt cannot change a committed plan.
	TestOpsReplayEnds map[string]time.Time
	// WorkItemsReplay is nil on a first attempt. On a replay of an occurrence whose
	// domain graph already committed (its sync run row exists) it holds, per
	// PlanSource.ID, the window end of the work-items unit that graph holds (a nil
	// end is an open end). A source with no entry has no committed work-items unit.
	// The failure streak moves between attempts, and its read can fail on one
	// attempt only (CHAOS-14036); a replay keeps what the graph holds, so that
	// the verifier does not quarantine the occurrence.
	WorkItemsReplay *WorkItemsReplay
	// ExecutedProof is the CHAOS-4060 durable, tri-state evidence snapshot:
	// which provider/dataset pairs have at least one live sync_run_units row
	// that completed with persisted-row evidence (proven), have been
	// attempted at all (any status), or neither (never-attempted, which
	// bootstraps through -- see providersync.ExecutedProofEvidence). A nil
	// pointer means this caller has not wired the gate and planning behaves
	// exactly as it did before CHAOS-4060. The production caller
	// (NativeMaterializer) always supplies a real, non-nil snapshot.
	ExecutedProof *providersync.ExecutedProofEvidence
	// CommittedUnits is nil on a first attempt. On a replay of an occurrence whose
	// domain graph already committed (its sync run row exists) it holds the
	// (source, dataset) pairs of the units that graph holds. The replay plans no
	// unit for a pair it does not hold, and the executed-proof gate does not read
	// ExecutedProof: the snapshot moves between attempts (a first plan of a pair
	// makes it attempted; another replica may hold a degraded snapshot), and a
	// replay that planned another unit set would be quarantined by the verifier
	// (CHAOS-14113). Every other gate still applies, so a committed unit no other
	// gate admits is still refused. In incremental mode a replay also keeps the
	// committed window start when a watermark that moved since can have given it
	// (CHAOS-14114, resolveWindowStart).
	CommittedUnits *CommittedUnits
	// PlannerManagedParent is true only for a planner-managed parent config
	// planned by a scheduled occurrence with no explicit dataset selector
	// (CHAOS-8773). Only then does "no enabled work-item family row" mean the
	// operator or a migration turned work items off, so only then does
	// BuildScheduledPlan report it. A manual selector that names other
	// datasets, or a source-scoped child config, never reports.
	PlannerManagedParent bool
	// LastWorkItemSuccessAt is the materializer's answer to "when did this
	// integration last finish a work-items unit with status success"
	// (CHAOS-8773); nil means never. The planner is pure and cannot read it;
	// the materializer loads it only when the work-item family list is empty.
	// It decides between a count only (opted out, never ran, or stopped long
	// ago) and a count plus WARN (stopped within workItemFamilyStoppedWarnWindow).
	LastWorkItemSuccessAt *time.Time
	// WorkItemClockAt is the DATABASE clock read in the same statement as
	// LastWorkItemSuccessAt. The WARN window is measured against it, never
	// against Now: Now is the occurrence's scheduled time, and a delayed or
	// retried occurrence is replayed oldest first, so an age taken from Now
	// goes negative and warns for a success that is long past the window.
	// Zero when LastWorkItemSuccessAt is nil or the read failed.
	WorkItemClockAt time.Time
}

// PlannedUnit is the complete secret-free unit row prior to persistence.
type PlannedUnit struct {
	OrgID          string          `json:"org_id"`
	IntegrationID  string          `json:"integration_id"`
	SourceID       string          `json:"source_id"`
	Provider       string          `json:"provider"`
	Dataset        string          `json:"dataset_key"`
	CostClass      string          `json:"cost_class"`
	Mode           string          `json:"mode"`
	WindowStart    *time.Time      `json:"window_start"`
	WindowEnd      *time.Time      `json:"window_end"`
	ProcessorFlags map[string]bool `json:"processor_flags"`
}

type datasetSpec struct {
	CostClass      string
	Incremental    bool
	ProcessorFlags map[string]bool
	LegacyTargets  []string
}

var supportedProviderDatasets = map[string]map[string]struct{}{
	"github":       setOf("repo-metadata", "commits", "commit-stats", "files", "blame", "prs", "pr-reviews", "pr-comments", "cicd", "tests", "deployments", "security", "work-items", "work-item-labels", "work-item-projects", "work-item-history", "work-item-comments"),
	"gitlab":       setOf("repo-metadata", "commits", "commit-stats", "files", "blame", "prs", "pr-reviews", "pr-comments", "cicd", "tests", "deployments", "incidents", "security", "work-items", "work-item-labels", "work-item-projects", "work-item-history", "work-item-comments", "feature-flags"),
	"jira":         setOf("incidents", "work-items", "work-item-labels", "work-item-projects", "work-item-history", "work-item-comments"),
	"linear":       setOf("work-items", "work-item-labels", "work-item-projects", "work-item-history", "work-item-comments"),
	"launchdarkly": setOf("feature-flags"),
	"pagerduty":    setOf("services", "business-services", "escalation-policies", "schedules", "on-calls", "users", "teams", "incidents", "incident-alerts", "incident-log-entries", "incident-notes"),
}

// CHAOS-4078 fold families, in the order supportedProviderDatasets lists
// them. prs is deliberately its own first member (mirrors the work-item
// family, whose canonical "work-items" is WORK_ITEM_DATASETS[0] on the
// Python side): a singleton "prs"-only selection folds through the same path
// as a multi-member selection, so there is exactly one code path, not two.
var prSocialFamilyDatasets = []string{"prs", "pr-reviews", "pr-comments"}
var testOpsFamilyDatasets = []string{"cicd", "tests"}

var lightDatasets = setOf(
	"repo-metadata", "incidents", "work-item-labels", "work-item-projects",
	"services", "business-services", "escalation-policies", "schedules", "users", "teams",
)
var heavyDatasets = setOf("commit-stats", "files", "blame", "tests")
var noWatermarkDatasets = setOf(
	"repo-metadata", "services", "business-services", "escalation-policies",
	"schedules", "on-calls", "users", "teams",
)

var processorFlagsByDataset = map[string]map[string]bool{
	"commits":      {"sync_git": true, "sync_commits": true},
	"commit-stats": {"sync_git": true, "sync_commit_stats": true},
	"files":        {"sync_git": true, "sync_files": true},
	"blame":        {"blame_only": true, "sync_blame": true},
	"prs":          {"sync_prs": true},
	"pr-reviews":   {"sync_prs": true},
	"pr-comments":  {"sync_prs": true},
	"cicd":         {"sync_cicd": true},
	"tests":        {"sync_tests": true},
	"deployments":  {"sync_deployments": true},
	"incidents":    {"sync_incidents": true},
	"security":     {"sync_security": true},
}

var legacyTargetsByDataset = map[string][]string{
	"repo-metadata": {"git"}, "commits": {"git"}, "commit-stats": {"git"}, "files": {"git"},
	"blame": {"blame"}, "prs": {"prs"}, "pr-reviews": {"prs"}, "pr-comments": {"prs"},
	"cicd": {"cicd"}, "tests": {"tests"}, "deployments": {"deployments"},
	"incidents": {"incidents"}, "security": {"security"},
	"work-items": {"work-items"}, "work-item-labels": {"work-items"},
	"work-item-projects": {"work-items"}, "work-item-history": {"work-items"},
	"work-item-comments": {"work-items"}, "feature-flags": {"feature-flags"},
	"services": {"operational"}, "business-services": {"operational"},
	"escalation-policies": {"operational"}, "schedules": {"operational"},
	"on-calls": {"operational"}, "users": {"operational"}, "teams": {"operational"},
	"incident-alerts": {"operational"}, "incident-log-entries": {"operational"},
	"incident-notes": {"operational"},
}

// BuildScheduledPlan is the pure scheduled planner. It deliberately rejects
// backfill: scheduled occurrences may be incremental or full-resync only.
func BuildScheduledPlan(input PlannerInput) ([]PlannedUnit, error) {
	if input.Mode == SyncModeBackfill {
		return nil, ErrBackfillScheduled
	}
	if input.Mode != SyncModeIncremental && input.Mode != SyncModeFullResync {
		return nil, fmt.Errorf("%w: unsupported sync run mode %q", ErrInvalidPlan, input.Mode)
	}
	if input.OrgID == "" || input.IntegrationID == "" || input.Now.IsZero() {
		return nil, ErrInvalidPlan
	}
	now := input.Now.UTC()
	before := now
	if input.Before != nil {
		before = input.Before.UTC()
	}
	units := make([]PlannedUnit, 0, len(input.Sources)*len(input.Datasets))
	reportedStoppedFamily := make(map[string]bool, 1)
	for _, source := range input.Sources {
		provider := strings.ToLower(source.Provider)
		if input.PlannerManagedParent && !reportedStoppedFamily[provider] {
			reportedStoppedFamily[provider] = true
			reportWorkItemFamilyNotEnabled(input, provider)
		}
		prsEnabled := false
		familyDatasets := workitemcontract.FamilyDatasets()
		family := make([]PlanDataset, 0, len(familyDatasets))
		prSocial := make([]PlanDataset, 0, len(prSocialFamilyDatasets))
		testOps := make([]PlanDataset, 0, len(testOpsFamilyDatasets))
		for _, dataset := range input.Datasets {
			spec, ok := datasetSpecification(provider, dataset.Key)
			if !ok {
				continue
			}
			if slices.Contains(spec.LegacyTargets, "prs") {
				prsEnabled = true
			}
			if slices.Contains(familyDatasets, dataset.Key) {
				family = append(family, dataset)
				continue
			}
			// CHAOS-4078: fold families are collapsed below, exactly like the
			// work-item family above. Defer them here, before the
			// RouteReady/Plannable gate -- an alias member is never
			// independently plannable by design, so gating it individually
			// would silently drop it instead of folding it onto its
			// canonical writer.
			if slices.Contains(prSocialFamilyDatasets, dataset.Key) {
				prSocial = append(prSocial, dataset)
				continue
			}
			if slices.Contains(testOpsFamilyDatasets, dataset.Key) {
				testOps = append(testOps, dataset)
				continue
			}
			// CHAOS-4054: plan only identities the execution registry says are
			// independently plannable. A pair that is not RouteReady is not
			// shipped. This reads the registry alone -- there is no route
			// enablement env plane to consult. Family datasets are excluded
			// from this check above: their admission is governed by the
			// atomic-family collapse below.
			descriptor, known := providersync.Descriptor(provider, dataset.Key)
			// CHAOS-4731: observe the gate's own verdict before acting on it,
			// so a pair silently stuck at executed_proof_unsatisfied (or any
			// other refusal) is visible on sync_plan_gate_total instead of
			// only inferable from ClickHouse row counts two months later.
			replayNoUnit := input.replayHoldsNoUnit(source.ID, dataset.Key)
			switch {
			case !known:
				globalPlanGateTelemetry.observe(provider, dataset.Key, planGateOutcomeUnknownPair)
			case !descriptor.RouteReady || !descriptor.Plannable:
				globalPlanGateTelemetry.observe(provider, dataset.Key, planGateOutcomeRouteNotReady)
			case replayNoUnit:
				slog.Default().Info("sync.plan.replay_no_unit",
					slog.String("provider", provider),
					slog.String("dataset", dataset.Key),
					slog.String("org_id", input.OrgID),
					slog.String("source_id", source.ID))
			case !input.executedProofSatisfied(descriptor):
				globalPlanGateTelemetry.observe(provider, dataset.Key, planGateOutcomeExecutedProofUnsatisfied)
				slog.Default().Warn("sync.plan.executed_proof_unsatisfied",
					slog.String("provider", provider),
					slog.String("dataset", dataset.Key),
					slog.String("org_id", input.OrgID),
					slog.String("source_id", source.ID))
			case input.executedProofWaived(descriptor):
				globalPlanGateTelemetry.observe(provider, dataset.Key, planGateOutcomeWaived)
			}
			if !known || !descriptor.RouteReady || !descriptor.Plannable ||
				// CHAOS-4060: fixture/golden proof no longer licenses new work
				// on its own -- a route must also have a live executed run
				// (or an explicit, dated operator waiver) before it plans
				// again. See providersync.ExecutedProofSatisfied.
				replayNoUnit || !input.executedProofSatisfied(descriptor) {
				continue
			}
			start, end, ok := resolveWindow(input, source, dataset, spec, now, before, dataset.Key)
			if !ok {
				// Already synced past the requested end (or a corrupt,
				// unrecoverable window): plan NO unit for this dataset rather
				// than a zero-width one that would finalize SUCCESS having
				// fetched nothing. See normalizeStampingWindow.
				continue
			}
			globalPlanGateTelemetry.observe(provider, dataset.Key, planGateOutcomePlanned)
			units = append(units, newPlannedUnit(input, source, dataset.Key, spec, start, end))
		}
		// Individual family ALIASES are deliberately unchecked above -- their
		// admission is the atomic-family collapse's business. The CANONICAL
		// claim this collapse emits ("work-items") is an ordinary plannable
		// identity, so gate it here, after collapse, the same way every
		// non-family dataset already is above.
		//
		// CHAOS-4078: extracted to a helper (buildWorkItemFamilyUnit) rather
		// than an early `continue` on an empty family -- a source with no
		// work-item-family datasets still needs the PR-social/TestOps fold
		// calls below to run.
		if unit, ok := buildWorkItemFamilyUnit(
			input, source, provider, now, before, family, familyDatasets, prsEnabled,
		); ok {
			units = append(units, unit)
		}

		// CHAOS-4078: fold the PR-social and TestOps alias families onto
		// their canonical writer, the same collapse shape as the work-item
		// family above but non-atomic (FOLD_CONTRIBUTING): only the datasets
		// this org actually enabled contribute a window and a completion
		// flag.
		if foldedUnit, ok := foldContributingFamilyUnit(
			input, source, provider, now, before, prSocial, canonicalPRSocialDataset,
		); ok {
			units = append(units, foldedUnit)
		}
		if foldedUnit, ok := foldContributingFamilyUnit(
			input, source, provider, now, before, testOps, canonicalTestOpsDataset,
		); ok {
			units = append(units, foldedUnit)
		}
	}
	return units, nil
}

// workItemFamilyProviders are the four providers whose work items ride the
// atomic work-item family. A work-item family row is opt-in for each of them.
var workItemFamilyProviders = []string{"github", "gitlab", "jira", "linear"}

// planHasWorkItemFamilyDataset reports whether the enabled dataset list holds
// at least one work-item family row the planner would collapse for provider.
// It is the single definition shared by the planner and the materializer, so
// the "ran before" query runs exactly when the planner reports.
func planHasWorkItemFamilyDataset(provider string, datasets []PlanDataset) bool {
	for _, dataset := range datasets {
		if !workitemcontract.IsFamilyDataset(dataset.Key) {
			continue
		}
		if _, ok := datasetSpecification(provider, dataset.Key); ok {
			return true
		}
	}
	return false
}

// PlanNeedsWorkItemLastSuccess reports whether the materializer must load the
// LastWorkItemSuccessAt fact for this plan: a scheduled planner-managed
// parent of a work-item provider whose enabled dataset list holds no family
// row.
func PlanNeedsWorkItemLastSuccess(provider string, plannerManaged bool, datasets []PlanDataset) bool {
	return plannerManaged && slices.Contains(workItemFamilyProviders, provider) &&
		!planHasWorkItemFamilyDataset(provider, datasets)
}

// reportWorkItemFamilyNotEnabled is the CHAOS-8773 signal. A parent config
// with no enabled work-item family row plans no work-items unit, and before
// this it did so with no log, no row and no metric: alembic 0108 turned such
// rows off on real deployments and work items stopped for weeks unseen.
// Every such plan counts on sync_plan_gate_total (outcome family_not_enabled).
// A WARN is added only when the integration finished a work-items unit
// within workItemFamilyStoppedWarnWindow, because work items are opt-in and a
// config that never ran them, or stopped long ago, is not a fault. The log
// call carries no error operand.
func reportWorkItemFamilyNotEnabled(input PlannerInput, provider string) {
	if !slices.Contains(workItemFamilyProviders, provider) ||
		planHasWorkItemFamilyDataset(provider, input.Datasets) {
		return
	}
	globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomeFamilyNotEnabled)
	ageDays, recent := workItemFamilyStoppedAgeDays(input.WorkItemClockAt, input.LastWorkItemSuccessAt)
	if !recent {
		return
	}
	slog.Default().Warn("sync.plan.work_item_family_stopped",
		slog.String("provider", provider),
		slog.String("org_id", input.OrgID),
		slog.String("integration_id", input.IntegrationID),
		slog.String("family", canonicalWorkItemsDataset),
		slog.Int("last_success_age_days", ageDays),
		slog.Int("warn_window_days", int(workItemFamilyStoppedWarnWindow/(24*time.Hour))))
}

// workItemFamilyStoppedWarnWindow bounds the WARN to recent history. A
// config whose operator turned work items off on purpose long ago still
// counts on sync_plan_gate_total every plan, but stops writing a WARN once
// its newest successful work-items unit is older than this. The WARN is not
// gated on sync_targets: the incident was a config whose target was absent
// while the operator believed work items were on.
const workItemFamilyStoppedWarnWindow = 14 * 24 * time.Hour

// workItemFamilyStoppedAgeDays returns the whole-day age of the newest
// successful work-items unit at now (the database clock) and whether it is inside the WARN window
// (a unit exactly the window old still warns). A nil last success (never ran)
// is outside it, and a last success after now (clock skew) is age zero.
func workItemFamilyStoppedAgeDays(now time.Time, lastSuccess *time.Time) (int, bool) {
	if lastSuccess == nil {
		return 0, false
	}
	age := now.Sub(*lastSuccess)
	if age < 0 {
		age = 0
	}
	if age > workItemFamilyStoppedWarnWindow {
		return 0, false
	}
	return int(age / (24 * time.Hour)), true
}

// buildWorkItemFamilyUnit collapses the atomic work-item family (all
// providers: work-items + its four aliases) onto its canonical
// "work-items" claim. Extracted from BuildScheduledPlan verbatim (CHAOS-4078)
// so an empty family no longer short-circuits the PR-social/TestOps folds
// that run after it in the same source iteration.
func buildWorkItemFamilyUnit(
	input PlannerInput, source PlanSource, provider string,
	now, before time.Time, family []PlanDataset, familyDatasets []string, prsEnabled bool,
) (PlannedUnit, bool) {
	if len(family) == 0 {
		return PlannedUnit{}, false
	}
	// A family whose canonical dataset runs a query the window does not bound (Jira fetch_all, a JQL
	// override) is planned as one window for every member: bounded windows would repeat that full query once
	// per window.
	fullQuery := false
	for _, member := range family {
		fullQuery = fullQuery || member.FullQuery
	}
	if fullQuery {
		members := make([]PlanDataset, len(family))
		for index, member := range family {
			member.FullQuery = true
			members[index] = member
		}
		family = members
	}
	if provider == "jira" && source.NonProjectJiraSource {
		// CHAOS-4582 defense-in-depth, ported verbatim (CHAOS-4602 team-lead
		// ruling): Jira's work-items route requires a real per-project
		// source, unlike Linear's org-wide search mode. A pre-existing
		// non-project source row (external_id the literal provider name,
		// with no explicit-project-scope marker and no config that actually
		// named a project called "JIRA") is guaranteed to 400 against Jira
		// on every attempt. Refuse to plan a work-items unit for it -- loud,
		// contained to this one source, never aborting the rest of this
		// integration's plan.
		slog.Default().Error("sync.plan.jira_source_not_a_project",
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID),
			slog.String("external_id", source.ExternalID),
			slog.String("error_category", "jira_source_not_a_project"))
		return PlannedUnit{}, false
	}
	canonicalDescriptor, known := providersync.Descriptor(
		provider, canonicalWorkItemsDataset,
	)
	// CHAOS-4731: same visibility as the non-family gate above.
	replayNoUnit := input.replayHoldsNoUnit(source.ID, canonicalWorkItemsDataset)
	switch {
	case !known:
		globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomeUnknownPair)
	case !canonicalDescriptor.RouteReady || !canonicalDescriptor.Plannable:
		globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomeRouteNotReady)
	case replayNoUnit:
		slog.Default().Info("sync.plan.replay_no_unit",
			slog.String("provider", provider),
			slog.String("dataset", canonicalWorkItemsDataset),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID))
	case !input.executedProofSatisfied(canonicalDescriptor):
		globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomeExecutedProofUnsatisfied)
		slog.Default().Warn("sync.plan.executed_proof_unsatisfied",
			slog.String("provider", provider),
			slog.String("dataset", canonicalWorkItemsDataset),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID))
	case input.executedProofWaived(canonicalDescriptor):
		globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomeWaived)
	}
	if !known || !canonicalDescriptor.RouteReady || !canonicalDescriptor.Plannable ||
		// CHAOS-4060: same executed-proof requirement as the non-family gate
		// in BuildScheduledPlan, applied to the canonical claim the family
		// collapse emits.
		replayNoUnit || !input.executedProofSatisfied(canonicalDescriptor) {
		return PlannedUnit{}, false
	}
	canonical, ok := datasetSpecification(provider, canonicalWorkItemsDataset)
	if !ok {
		return PlannedUnit{}, false
	}
	// Each family dataset owns its own watermark identity, so resolve each
	// one independently and merge -- earliest start (a nil start means "no
	// lower bound" and wins), latest end. CHAOS-3412: a family dataset
	// already synced past the requested end resolves to ZERO windows and is
	// DROPPED before the merge; if none contribute, the whole composite is
	// dropped. Mirrors _build_work_item_family_units' `contributing` filter,
	// which exists because the pre-fix index-aligned merge raised on a
	// mismatched window count and took down a merely partially-caught-up
	// plan.
	streak := input.FailureStreaks[source.ID]
	committedEnd, hasCommitted := input.WorkItemsReplay.committed(source.ID)
	if input.WorkItemsReplay != nil && !hasCommitted {
		slog.Default().Info("sync.plan.work_items_replay_no_unit",
			slog.String("provider", provider),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID))
		return PlannedUnit{}, false
	}
	if !hasCommitted && streak.SlowedDownAt(now) {
		globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomeSlowedDown)
		slog.Default().Info("sync.plan.work_items_slowed_down",
			slog.String("provider", provider),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID),
			slog.String("cause_class", streak.Class),
			slog.Int("failures_in_a_row", streak.Count),
			slog.Time("last_failure_at", streak.LastAt),
			slog.Duration("retry_interval", providersync.FailureStreakRetryInterval))
		return PlannedUnit{}, false
	}
	var earliest *time.Time
	var latest time.Time
	contributing := make([]PlanDataset, 0, len(family))
	openStart := false
	for _, dataset := range family {
		spec, ok := datasetSpecification(provider, dataset.Key)
		if !ok {
			continue
		}
		start, end, ok := resolveWindow(input, source, dataset, spec, now, before, canonicalWorkItemsDataset)
		if !ok {
			continue
		}
		contributing = append(contributing, dataset)
		if latest.IsZero() || end.After(latest) {
			latest = end
		}
		if start == nil {
			openStart = true
			continue
		}
		if earliest == nil || start.Before(*earliest) {
			value := *start
			earliest = &value
		}
	}
	if len(contributing) == 0 {
		return PlannedUnit{}, false
	}
	if openStart {
		earliest = nil
	}
	// The members are capped one by one above, each from its OWN start, so the
	// merged span (earliest start, latest end) can still be wider than one
	// capped window when their watermarks differ. The unit's size follows the
	// merged span, so the same rule is applied to it. The end only moves in
	// (clause C4): a member whose start is later than the capped end is
	// covered by a later tick, and the monotonic watermark write keeps its
	// watermark where it is.
	uncapped := latest
	mergedClass := PlannedWindowClass(provider, canonicalWorkItemsDataset, canonical.CostClass, fullQuery)
	if fullQuery {
		globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomeFullQueryWindow)
		slog.Default().Info("sync.plan.work_items_full_query_window",
			slog.String("provider", provider),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID),
			slog.String("reason", "the dataset query is not bounded by the window (fetch_all or a JQL override)"))
	}
	latest = applyHeavyWindowRatchet(input.Mode, mergedClass, earliest, latest, input.WatermarkOverlap)
	if latest.Before(uncapped) && earliest != nil {
		slog.Default().Debug("sync.plan.work_items_window_capped",
			slog.String("provider", provider),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID),
			slog.Duration("window_before", uncapped.Sub(*earliest)),
			slog.Duration("window_after", latest.Sub(*earliest)))
	}
	if replayed, ok := replayedWorkItemsEnd(earliest, latest, committedEnd); ok {
		if !replayed.Equal(latest) {
			slog.Default().Info("sync.plan.work_items_window_replayed",
				slog.String("provider", provider),
				slog.String("org_id", input.OrgID),
				slog.String("source_id", source.ID),
				slog.Duration("window", replayed.Sub(*earliest)))
		}
		latest = replayed
	} else if halved, ok := halveWindowAfterFailures(earliest, latest, streak); ok {
		slog.Default().Info("sync.plan.work_items_window_halved",
			slog.String("provider", provider),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID),
			slog.String("cause_class", streak.Class),
			slog.Int("size_or_time_failures_in_a_row", streak.ShrinkCount),
			slog.Duration("window_before", latest.Sub(*earliest)),
			slog.Duration("window_after", halved.Sub(*earliest)))
		latest = halved
	}
	flags := cloneFlags(canonical.ProcessorFlags)
	// CHAOS-3606: the native work-item route has one indivisible all-five
	// writer. A sibling with an empty/caught-up window still has no
	// independent owner while this canonical unit executes, so its literal
	// flag records route ownership rather than contribution to the merged
	// window above.
	//
	// CHAOS-4054: unconditional for every atomic family, matching
	// _build_work_item_family_units and the now-unconditional strict
	// admission in providerunit.validateProviderFamilyExecutionClaim.
	// Stamping only the contributing aliases for gitlab/jira/linear would
	// mint a canonical claim the executor must reject as incomplete — a
	// self-inflicted route-fault loop the moment one sibling is caught up.
	for _, dataset := range familyDatasets {
		flags[familyDatasetFlag(dataset)] = true
	}
	if provider == "github" {
		// CHAOS-646: thread the PRS-as-work-items signal onto the composite
		// so _work_item_kwargs sets include_pull_requests correctly.
		flags["sync_prs"] = prsEnabled
	}
	unit := newPlannedUnit(input, source, canonicalWorkItemsDataset, canonical, earliest, latest)
	unit.ProcessorFlags = flags
	globalPlanGateTelemetry.observe(provider, canonicalWorkItemsDataset, planGateOutcomePlanned)
	return unit, true
}

// foldContributingFamilyUnit collapses a non-atomic alias family (CHAOS-4078:
// github/gitlab PR-social {prs,pr-reviews,pr-comments}->prs and TestOps
// {cicd,tests}->cicd) onto its canonical writer. Unlike BuildScheduledPlan's
// work-item-family block above, membership is NOT all-or-nothing: only the
// datasets the org actually enabled (“members“) contribute a window and
// receive a “family_dataset_<key>“ completion flag, mirroring the shape
// PostgresRepository.Complete already used for every non-github work-item
// provider.
func foldContributingFamilyUnit(
	input PlannerInput, source PlanSource, provider string,
	now, before time.Time, members []PlanDataset, canonicalDataset string,
) (PlannedUnit, bool) {
	if len(members) == 0 {
		return PlannedUnit{}, false
	}
	canonicalDescriptor, known := providersync.Descriptor(provider, canonicalDataset)
	// CHAOS-4731: same visibility as the two work-item gates above.
	replayNoUnit := input.replayHoldsNoUnit(source.ID, canonicalDataset)
	switch {
	case !known:
		globalPlanGateTelemetry.observe(provider, canonicalDataset, planGateOutcomeUnknownPair)
	case !canonicalDescriptor.RouteReady || !canonicalDescriptor.Plannable:
		globalPlanGateTelemetry.observe(provider, canonicalDataset, planGateOutcomeRouteNotReady)
	case replayNoUnit:
		slog.Default().Info("sync.plan.replay_no_unit",
			slog.String("provider", provider),
			slog.String("dataset", canonicalDataset),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID))
	case !input.executedProofSatisfied(canonicalDescriptor):
		globalPlanGateTelemetry.observe(provider, canonicalDataset, planGateOutcomeExecutedProofUnsatisfied)
		slog.Default().Warn("sync.plan.executed_proof_unsatisfied",
			slog.String("provider", provider),
			slog.String("dataset", canonicalDataset),
			slog.String("org_id", input.OrgID),
			slog.String("source_id", source.ID))
	case input.executedProofWaived(canonicalDescriptor):
		globalPlanGateTelemetry.observe(provider, canonicalDataset, planGateOutcomeWaived)
	}
	if !known || !canonicalDescriptor.RouteReady || !canonicalDescriptor.Plannable ||
		replayNoUnit || !input.executedProofSatisfied(canonicalDescriptor) {
		return PlannedUnit{}, false
	}
	canonicalSpec, ok := datasetSpecification(provider, canonicalDataset)
	if !ok {
		return PlannedUnit{}, false
	}
	// Each member owns its own watermark identity, so resolve independently
	// using each member's OWN configured row (never the canonical identity),
	// then merge (earliest start, latest end) -- exactly the work-item
	// family's contributing-filter shape, which is what keeps watermark
	// loading correct without loadPlanWatermarks needing any change: a
	// pr-comments-only selection reads the pr-comments watermark row it
	// actually wrote.
	var earliest *time.Time
	var latest time.Time
	contributing := make([]PlanDataset, 0, len(members))
	openStart := false
	for _, dataset := range members {
		spec, ok := datasetSpecification(provider, dataset.Key)
		if !ok {
			continue
		}
		start, end, ok := resolveWindow(input, source, dataset, spec, now, before, canonicalDataset)
		if !ok {
			continue
		}
		contributing = append(contributing, dataset)
		if latest.IsZero() || end.After(latest) {
			latest = end
		}
		if start == nil {
			openStart = true
			continue
		}
		if earliest == nil || start.Before(*earliest) {
			value := *start
			earliest = &value
		}
	}
	if len(contributing) == 0 {
		return PlannedUnit{}, false
	}
	if openStart {
		earliest = nil
	}
	flags := cloneFlags(canonicalSpec.ProcessorFlags)
	// CHAOS-4078: fan the completion flag -- and each member's own processor
	// flags -- back only to the datasets that actually CONTRIBUTED a window
	// this tick, never every configured member. A caught-up sibling (e.g.
	// "tests" already past `before` while "cicd" still has work) must not be
	// stamped as processed: it did not run and its watermark must not be
	// touched. This is the opposite of the work-item family's unconditional
	// all-members stamp, which is a deliberate exception for that one atomic
	// family, not the default here.
	//
	// The stamped unit keeps the CANONICAL identity's own cost class
	// unconditionally, never a member's -- CHAOS-4078 review round 3: an
	// earlier version of this fold tried to upgrade to the heaviest
	// contributing member's class (e.g. stamping "heavy" under the canonical
	// "cicd" dataset_key when "tests" contributed), but
	// providersync.Unit.Validate() requires cost_class to exactly match the
	// checked-in capability registry's value for (provider, dataset_key) --
	// "cicd" is registered MEDIUM, full stop, so a "heavy"-stamped cicd unit
	// fails claim validation after being marked running and strands the run.
	// The heavy incremental-window ratchet already caps "tests"'s own window
	// correctly via its OWN spec in resolveWindow above; that per-member
	// window sizing is untouched by this.
	for _, dataset := range contributing {
		flags[familyDatasetFlag(dataset.Key)] = true
		memberSpec, ok := datasetSpecification(provider, dataset.Key)
		if !ok {
			continue
		}
		for flagName, flagValue := range memberSpec.ProcessorFlags {
			flags[flagName] = flagValue
		}
	}
	if canonicalDataset == canonicalTestOpsDataset {
		latest = narrowTestOpsWindow(input, source, provider, contributing, earliest, latest)
	}
	unit := newPlannedUnit(input, source, canonicalDataset, canonicalSpec, earliest, latest)
	unit.ProcessorFlags = flags
	globalPlanGateTelemetry.observe(provider, canonicalDataset, planGateOutcomePlanned)
	return unit, true
}

// narrowTestOpsWindow bounds the merged window of the folded tests/cicd unit
// (CHAOS-13827). The members are capped one by one in resolveWindow, but cicd
// is MEDIUM and uncapped, so the merged span (earliest start, latest end) of a
// source behind on both members was the whole gap. The HEAVY cap then applies
// to the merged span when a HEAVY member contributes, as the work-item family
// does. Then each budget-blocked unit among the source's newest units halves
// the span. Only the end moves in (clause C4): the watermarks stamp at the new
// end and the next unit continues from there. A replay of an occurrence whose
// domain graph already committed keeps the committed end when the narrowing
// could have produced it from the same window (TestOpsReplayEnds).
func narrowTestOpsWindow(
	input PlannerInput, source PlanSource, provider string, contributing []PlanDataset,
	earliest *time.Time, latest time.Time,
) time.Time {
	if input.Mode != SyncModeIncremental || earliest == nil {
		return latest
	}
	for _, dataset := range contributing {
		spec, ok := datasetSpecification(provider, dataset.Key)
		if ok && PlannedWindowClass(provider, dataset.Key, spec.CostClass, dataset.FullQuery) == heavyCostClass {
			latest = applyHeavyWindowRatchet(input.Mode, heavyCostClass, earliest, latest, input.WatermarkOverlap)
			break
		}
	}
	if committed, replay := input.TestOpsReplayEnds[source.ID]; replay {
		if committed.Equal(latest) {
			return latest
		}
		for _, candidate := range providersync.TestOpsNarrowingCandidates(earliest, latest) {
			if candidate.Equal(committed) {
				slog.Default().Info("sync.plan.testops_window_replayed",
					slog.String("provider", provider),
					slog.String("org_id", input.OrgID),
					slog.String("source_id", source.ID),
					slog.Duration("window", committed.Sub(*earliest)))
				return committed
			}
		}
	}
	blocked := input.TestOpsBudgetBlocked[source.ID]
	narrowed, ok := providersync.NarrowTestOpsWindow(earliest, latest, blocked)
	if !ok {
		return latest
	}
	slog.Default().Info("sync.plan.testops_window_narrowed",
		slog.String("provider", provider),
		slog.String("org_id", input.OrgID),
		slog.String("source_id", source.ID),
		slog.Int("budget_blocked_units", blocked),
		slog.Duration("window_before", latest.Sub(*earliest)),
		slog.Duration("window_after", narrowed.Sub(*earliest)))
	return narrowed
}

// resolveWindow is the single window pipeline every planned unit goes through:
// resolve the start, apply the HEAVY incremental ratchet, then enforce the
// watermark-stamping postcondition. ok=false means "plan no unit".
func resolveWindow(
	input PlannerInput, source PlanSource, dataset PlanDataset, spec datasetSpec,
	now, before time.Time, unitDataset string,
) (*time.Time, time.Time, bool) {
	start := resolveWindowStart(input, source, dataset, spec, now, unitDataset)
	class := PlannedWindowClass(source.Provider, dataset.Key, spec.CostClass, dataset.FullQuery)
	end := applyHeavyWindowRatchet(input.Mode, class, start, before, input.WatermarkOverlap)
	return normalizeStampingWindow(start, end, now, input.WatermarkOverlap)
}

// WindowRatchetClass is the class the incremental window ratchet scopes on
// for one provider dataset: the registry cost class, except that a work-item
// family dataset of a provider in workItemWindowBoundedProviders is ratcheted
// like a HEAVY one.
//
// A work-items unit is one in-memory batch per destination table, bounded at
// 200,000 rows and 128 MiB a table and at the job time limit, and its size is
// linear in the window span exactly as a HEAVY unit's is. A first sync or a
// long catch-up planned as ONE window can exceed those bounds for a large
// source; it is then refused after the whole fetch, no watermark is stamped,
// and the next tick plans the identical unfittable span for ever -- the
// failure mode the ratchet exists to remove.
//
// The registry cost class itself stays untouched on purpose. It also selects
// the provider request budget and the dispatch admission cap (4/2/1 by
// class), and a planned unit's cost_class must equal the capability
// registry's value or claim validation rejects it. Only the WINDOW rule
// widens here.
func WindowRatchetClass(provider, dataset, costClass string) string {
	if _, bounded := workItemWindowBoundedProviders[strings.ToLower(provider)]; bounded &&
		workitemcontract.IsFamilyDataset(dataset) {
		return heavyCostClass
	}
	return costClass
}

// PlannedWindowClass is the class the window ratchet scopes on for a planned dataset: WindowRatchetClass,
// except that a dataset whose own query the unit window does not bound (fullQuery) skips the ratchet and
// keeps its registry class. The planner and the sync admin freshness view both decide through it.
func PlannedWindowClass(provider, dataset, costClass string, fullQuery bool) string {
	if fullQuery {
		return costClass
	}
	return WindowRatchetClass(provider, dataset, costClass)
}

// workItemWindowBoundedProviders are the providers whose work-items route
// leaves out every item updated after the window END, so a capped window is a
// smaller unit: GitHub skips those issues and pull requests after the list
// call, Linear filters updatedAt on both ends, GitLab sends updated_before on
// the issues and merge-requests lists, and Jira's JQL has an upper date bound
// (CHAOS-8805, and no open-issue clause). All four providers of the family.
var workItemWindowBoundedProviders = setOf("github", "linear", "gitlab", "jira")

func resolveWindowStart(input PlannerInput, source PlanSource, dataset PlanDataset, spec datasetSpec, now time.Time, unitDataset string) *time.Time {
	depth := resolveInitialSyncDepth(dataset.InitialDepthDays, input.IntegrationDepthDays, input.TierBackfillDaysCap)
	depthStart := now.AddDate(0, 0, -depth)
	if input.Mode != SyncModeIncremental {
		return &depthStart
	}
	if !spec.Incremental {
		return nil
	}
	start := depthStart
	if watermark, ok := input.Watermarks[WatermarkKey{SourceID: source.ExternalID, Dataset: dataset.Key}]; ok {
		start = watermark.UTC().Add(-max(input.WatermarkOverlap, 0))
	}
	// Another unit of the source can move the watermark while the occurrence waits for its replay (CHAOS-14114). A
	// watermark only moves forward, so a committed start at or before this one is one an earlier watermark gave, or
	// the depth start; the replay keeps it and plans the committed window. A later one is not kept, so the verifier
	// still refuses it.
	if committed, ok := input.replayStart(source.ID, unitDataset, dataset.Key); ok &&
		(!committed.After(start) || committed.Equal(depthStart)) {
		return &committed
	}
	return &start
}

// incrementalHeavyMaxWindowDays is the configured HEAVY incremental window cap
// in days (CHAOS-3412 clause C1): SYNC_INCREMENTAL_HEAVY_MAX_WINDOW_DAYS when
// it parses to a POSITIVE integer, otherwise the 7-day default. Zero, negative
// and non-integer values fall back to the default rather than erroring --
// refusing to plan would recreate the do-nothing failure mode the ratchet
// exists to kill.
//
// TrimSpace matches Python's int(), which strips surrounding whitespace. The
// two acceptances NOT ported -- underscore digit separators and non-ASCII
// decimal digits -- are the accepted grammar restriction documented on
// boundedEnvInt; a value only Python would accept warns via
// warnUnparseableEnvInt rather than falling back in silence.
//
// A non-POSITIVE value is not routed through that warning: Python falls back
// on it identically (planner.py:735-743), so there is no divergence to
// announce, and the CHAOS-3412 clause C1 contract already states the
// fall-back as intended behaviour.
func incrementalHeavyMaxWindowDays() int {
	raw, ok := os.LookupEnv(incrementalHeavyMaxWindowDaysEnv)
	if !ok {
		return defaultIncrementalHeavyMaxWindowDays
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		warnUnparseableEnvInt(incrementalHeavyMaxWindowDaysEnv, raw, defaultIncrementalHeavyMaxWindowDays)
		return defaultIncrementalHeavyMaxWindowDays
	}
	if value <= 0 {
		return defaultIncrementalHeavyMaxWindowDays
	}
	return value
}

// effectiveHeavyMaxWindow is the cap clamped to STRICTLY exceed the watermark
// overlap (CHAOS-3412 clause C8), mirroring Python's
// _effective_heavy_max_window_days.
//
// The incremental read starts at `watermark - overlap`, so a capped window
// spans [W-overlap, W-overlap+cap]. When overlap >= cap that end lands at or
// before W itself, and the monotonic watermark write silently DISCARDS it:
// every later tick re-plans the identical slice, re-fetches it, and reports
// SUCCESS while the watermark never moves -- the same permanent stall wearing
// a different hat. floor(overlap_days)+1 is strictly greater than the overlap
// for any real overlap value, so every successful capped run advances by a
// positive amount.
//
// The clamp is LOUD but never fatal, deliberately: failing closed here would
// reproduce the do-nothing failure mode. A visibly clamped window is wider and
// more expensive than the operator asked for, but it makes progress, and the
// warning names both values so the misconfiguration can be corrected.
func effectiveHeavyMaxWindow(overlap time.Duration) time.Duration {
	capDays := incrementalHeavyMaxWindowDays()
	capWindow := time.Duration(capDays) * 24 * time.Hour
	if overlap <= 0 {
		return capWindow
	}
	overlapSeconds := int64(overlap / time.Second)
	minCapDays := overlapSeconds/int64(24*time.Hour/time.Second) + 1
	if minCapDays <= int64(capDays) {
		return capWindow
	}
	minCapWindow := time.Duration(minCapDays) * 24 * time.Hour
	type clampKey struct {
		capDays        int
		overlapSeconds int64
	}
	if _, warned := warnedCapClamps.LoadOrStore(
		clampKey{capDays: capDays, overlapSeconds: overlapSeconds}, true,
	); !warned {
		slog.Default().Warn(
			"sync.planner.heavy_window_cap_clamped_below_watermark_overlap",
			slog.Int("configured_cap_days", capDays),
			slog.Int64("watermark_overlap_seconds", overlapSeconds),
			slog.Int64("effective_cap_days", minCapDays),
			slog.String("reason",
				"SYNC_WATERMARK_OVERLAP >= SYNC_INCREMENTAL_HEAVY_MAX_WINDOW_DAYS "+
					"would stall the HEAVY incremental ratchet: every capped window "+
					"would end at or before its own watermark and the monotonic "+
					"watermark write would be discarded. Widening the cap so each "+
					"run makes progress. Lower SYNC_WATERMARK_OVERLAP or raise "+
					"SYNC_INCREMENTAL_HEAVY_MAX_WINDOW_DAYS to remove this clamp."),
		)
	}
	return minCapWindow
}

// applyHeavyWindowRatchet caps a HEAVY dataset's INCREMENTAL window span
// (CHAOS-3412 clauses C2-C6), mirroring the ratchet block in Python's
// _resolve_windows.
//
//   - C2 SCOPE: HEAVY cost class, resolved from the dataset registry, and the
//     work-item family of the providers WindowRatchetClass names.
//   - C3 APPLICATION: both incremental sub-cases -- cold start (no watermark)
//     AND behind-watermark. A long-idle org ratchets like a cold-start one.
//   - C4 DIRECTION: a MIN, never an assignment. window_start never moves, and
//     a watermark already inside the cap keeps its natural end; a tighter
//     requested `before` still wins.
//   - C5 OPEN START: a nil start (WatermarkBehavior.NONE) is never capped and
//     the cap must not synthesize one.
//   - C6 UNIT SHAPE: this caps ONE window; it never splits the unit into
//     several. Continuation is the next scheduled tick.
//
// Unit cost is linear in window span, so a HEAVY dataset cold-starting on a
// wide initial depth planned one window that could not fit the sync budget:
// the unit was deferred, no watermark was stamped, and the next tick recomputed
// the identical unfittable span forever. On success the watermark stamps at the
// window END (clause C7), so successive ticks ratchet forward.
func applyHeavyWindowRatchet(
	mode string, costClass string, start *time.Time, end time.Time, overlap time.Duration,
) time.Time {
	if mode != SyncModeIncremental || costClass != heavyCostClass || start == nil {
		return end
	}
	capped := start.UTC().Add(effectiveHeavyMaxWindow(overlap))
	if capped.Before(end) {
		return capped
	}
	return end
}

// normalizeStampingWindow is the shared postcondition for every mode whose
// SUCCESS path stamps a watermark -- INCREMENTAL and FULL_RESYNC -- mirroring
// Python's _watermark_stamping_window (CHAOS-3412 clauses C10(a) and C11).
// BACKFILL is deliberately outside it and this planner rejects backfill
// outright.
//
//  1. The end is clamped to `now`. A future `before` would otherwise persist a
//     FUTURE watermark and the next run would start in the future, silently
//     skipping everything up to it.
//
//  2. A resolved start AHEAD of now is corrupt state, not a window: it can only
//     come from a skewed provider watermark or from pre-fix planner code that
//     persisted a future window end. Left alone, rule 3 plans ZERO units, the
//     run finalizes FAILED, and with no unit there is nothing left to re-stamp
//     the watermark -- a permanent stall. Clamp back to a bounded recovery
//     window and warn loudly, naming the stored value, the clamp and the
//     residual gap.
//
//  3. An empty or inverted window (end <= start) plans ZERO units. Persisting
//     since_at >= before_at is worse than useless: the budget's window-span
//     helper floors a negative span to 1, so an inverted unit is admitted at
//     the CHEAPEST possible cost, fetches nothing, and finalizes SUCCESS -- a
//     false coverage claim.
//
// Returns ok=false for "plan no unit for this dataset". A plan that resolves
// zero units in total finalizes FAILED by pre-existing semantics; that is the
// decided-correct outcome (loud beats a false-coverage SUCCESS) and Go must
// not "helpfully" convert it into success.
func normalizeStampingWindow(
	start *time.Time, end time.Time, now time.Time, overlap time.Duration,
) (*time.Time, time.Time, bool) {
	now = now.UTC()
	end = end.UTC()
	if end.After(now) {
		end = now
	}
	if start == nil {
		return nil, end, true
	}
	resolved := start.UTC()
	if resolved.After(now) {
		recovery := futureWatermarkRecoveryWindow
		if overlap > recovery {
			recovery = overlap
		}
		healed := now.Add(-recovery)
		slog.Default().Warn(
			"sync.planner.future_watermark_clamped",
			slog.String("resolved_window_start", resolved.Format(time.RFC3339Nano)),
			slog.String("now", now.Format(time.RFC3339Nano)),
			slog.Int64("watermark_overlap_seconds", int64(overlap/time.Second)),
			slog.String("healed_window_start", healed.Format(time.RFC3339Nano)),
			slog.String("reason",
				"resolved window start is ahead of now, which means the stored "+
					"watermark is corrupt. Planning a bounded recovery window so a "+
					"unit runs and re-stamps a sane watermark. Records between the "+
					"true last-synced point and this recovery window are NOT "+
					"re-fetched -- run a bounded backfill if that span matters."),
		)
		resolved = healed
	}
	if !end.After(resolved) {
		return nil, time.Time{}, false
	}
	healedStart := resolved
	return &healedStart, end, true
}

func resolveInitialSyncDepth(dataset, integration, tierCap *int) int {
	depth := defaultInitialSyncDepthDays
	if integration != nil {
		depth = *integration
	}
	if dataset != nil {
		depth = *dataset
	}
	if tierCap != nil && *tierCap < depth {
		depth = *tierCap
	}
	if depth < 1 {
		return 1
	}
	return depth
}

func newPlannedUnit(input PlannerInput, source PlanSource, dataset string, spec datasetSpec, start *time.Time, end time.Time) PlannedUnit {
	end = end.UTC()
	return PlannedUnit{
		OrgID: input.OrgID, IntegrationID: input.IntegrationID, SourceID: source.ID,
		Provider: strings.ToLower(source.Provider), Dataset: dataset, CostClass: spec.CostClass,
		Mode: input.Mode, WindowStart: start, WindowEnd: &end, ProcessorFlags: cloneFlags(spec.ProcessorFlags),
	}
}

func datasetSpecification(provider, dataset string) (datasetSpec, bool) {
	supported, ok := supportedProviderDatasets[strings.ToLower(provider)]
	if !ok {
		return datasetSpec{}, false
	}
	if _, ok := supported[dataset]; !ok {
		return datasetSpec{}, false
	}
	cost := "medium"
	if _, ok := lightDatasets[dataset]; ok {
		cost = "light"
	} else if _, ok := heavyDatasets[dataset]; ok {
		cost = "heavy"
	}
	flags := cloneFlags(processorFlagsByDataset[dataset])
	targets := slices.Clone(legacyTargetsByDataset[dataset])
	if provider == "pagerduty" && dataset == "incidents" {
		targets = []string{"operational"}
	}
	if provider == "jira" && dataset == "incidents" {
		cost = "medium"
		flags = map[string]bool{}
		targets = []string{"operational"}
	}
	_, noWatermark := noWatermarkDatasets[dataset]
	return datasetSpec{CostClass: cost, Incremental: !noWatermark, ProcessorFlags: flags, LegacyTargets: targets}, true
}

func familyDatasetFlag(dataset string) string {
	return familyDatasetFlagPrefix + strings.ReplaceAll(dataset, "-", "_")
}

func cloneFlags(flags map[string]bool) map[string]bool {
	result := make(map[string]bool, len(flags))
	for key, value := range flags {
		result[key] = value
	}
	return result
}

func setOf(values ...string) map[string]struct{} {
	result := make(map[string]struct{}, len(values))
	for _, value := range values {
		result[value] = struct{}{}
	}
	return result
}

// halveWindowAfterFailures shortens the end of a work-items window to
// span / 2^failures after a run of size or time-limit failures (CHAOS-8802),
// never below providersync.WindowHalvingFloor and never past the natural end.
// An open start has no span to halve. The watermark stamps at the new end, so
// the following runs continue from there.
func halveWindowAfterFailures(start *time.Time, end time.Time, streak providersync.FailureStreak) (time.Time, bool) {
	if start == nil || !streak.ShrinksWindow() {
		return end, false
	}
	span := end.Sub(*start)
	halved := span
	for i := 0; i < streak.ShrinkCount && halved > providersync.WindowHalvingFloor; i++ {
		halved /= 2
	}
	if halved < providersync.WindowHalvingFloor {
		halved = providersync.WindowHalvingFloor
	}
	if halved >= span {
		return end, false
	}
	return start.Add(halved), true
}

// WorkItemsReplay is what the committed domain graph of an occurrence holds for the work-items family.
type WorkItemsReplay struct {
	// Units maps PlanSource.ID to the window end of the committed work-items unit; nil is an open end.
	Units map[string]*time.Time
}

func (replay *WorkItemsReplay) committed(sourceID string) (*time.Time, bool) {
	if replay == nil {
		return nil, false
	}
	end, ok := replay.Units[sourceID]
	return end, ok
}

// replayedWorkItemsEnd reports the committed end when a replay may keep it: it is the planned end, or an end the
// failure-streak halving of the same window can produce (1 to RecentTerminalUnitsLimit shrinking failures). Any
// other committed end is not kept, so the verifier still refuses it.
func replayedWorkItemsEnd(start *time.Time, end time.Time, committed *time.Time) (time.Time, bool) {
	if start == nil || committed == nil {
		return end, false
	}
	same := func(candidate time.Time) bool {
		return candidate.Equal(*committed) || candidate.Truncate(time.Microsecond).Equal(*committed)
	}
	if same(end) {
		return *committed, true
	}
	for count := 1; count <= providersync.RecentTerminalUnitsLimit; count++ {
		halved, ok := halveWindowAfterFailures(start, end, providersync.FailureStreak{Count: count, ShrinkCount: count})
		if !ok {
			break
		}
		if same(halved) {
			return *committed, true
		}
	}
	return end, false
}

// CommittedUnits is the set of (PlanSource.ID, dataset key) pairs the committed domain graph of an occurrence holds a
// unit for, with the window start and the processor flags of each unit.
type CommittedUnits struct {
	pairs  map[[2]string]bool
	starts map[[2]string]committedUnitStart
}

// committedUnitStart is the window start (nil is open) and the processor flags of the committed unit of a pair. many
// marks a pair with more than one unit: it gives no single start.
type committedUnitStart struct {
	at    *time.Time
	flags map[string]bool
	many  bool
}

func (committed *CommittedUnits) addUnit(sourceID, dataset string, start *time.Time, flags map[string]bool) {
	committed.add(sourceID, dataset)
	if committed.starts == nil {
		committed.starts = make(map[[2]string]committedUnitStart)
	}
	key := [2]string{sourceID, dataset}
	if _, seen := committed.starts[key]; seen {
		committed.starts[key] = committedUnitStart{many: true}
		return
	}
	committed.starts[key] = committedUnitStart{at: start, flags: flags}
}

func (committed *CommittedUnits) start(sourceID, dataset string) (committedUnitStart, bool) {
	if committed == nil {
		return committedUnitStart{}, false
	}
	unit, ok := committed.starts[[2]string{sourceID, dataset}]
	if !ok || unit.many {
		return committedUnitStart{}, false
	}
	return unit, true
}

// replayStart is the window start of the committed unit (unitDataset) that dataset contributed to on an earlier
// attempt of the occurrence: the unit's own dataset, or a family member its flags name. ok is false on a first
// attempt, outside incremental mode (no watermark is read) and for an open start.
func (input PlannerInput) replayStart(sourceID, unitDataset, dataset string) (time.Time, bool) {
	if input.Mode != SyncModeIncremental {
		return time.Time{}, false
	}
	unit, ok := input.CommittedUnits.start(sourceID, unitDataset)
	if !ok || unit.at == nil {
		return time.Time{}, false
	}
	family := false
	for flag := range unit.flags {
		family = family || strings.HasPrefix(flag, familyDatasetFlagPrefix)
	}
	if family && !unit.flags[familyDatasetFlag(dataset)] || !family && dataset != unitDataset {
		return time.Time{}, false
	}
	return unit.at.UTC(), true
}

func (committed *CommittedUnits) add(sourceID, dataset string) {
	if committed.pairs == nil {
		committed.pairs = make(map[[2]string]bool)
	}
	committed.pairs[[2]string{sourceID, dataset}] = true
}

func (committed *CommittedUnits) holds(sourceID, dataset string) bool {
	return committed.pairs[[2]string{sourceID, dataset}]
}

// replayHoldsNoUnit reports a replay whose committed graph holds no unit for the pair. The planner plans none for it:
// the committed graph cannot take another unit, and the verifier would refuse it.
func (input PlannerInput) replayHoldsNoUnit(sourceID, unitDataset string) bool {
	return input.CommittedUnits != nil && !input.CommittedUnits.holds(sourceID, unitDataset)
}

// executedProofSatisfied is the executed-proof gate. On a replay the committed graph decides it (replayHoldsNoUnit),
// never the snapshot; on a first attempt it is the waiver or the evidence snapshot.
func (input PlannerInput) executedProofSatisfied(descriptor providersync.CompleteRouteDescriptor) bool {
	if input.CommittedUnits != nil {
		return true
	}
	return descriptor.ExecutedProofSatisfied(input.ExecutedProof)
}

// executedProofWaived is true only when a waiver let a pair through that the evidence alone would have refused.
func (input PlannerInput) executedProofWaived(descriptor providersync.CompleteRouteDescriptor) bool {
	if input.CommittedUnits != nil || descriptor.ExecutedProofWaiver == nil {
		return false
	}
	withoutWaiver := descriptor
	withoutWaiver.ExecutedProofWaiver = nil
	return !withoutWaiver.ExecutedProofSatisfied(input.ExecutedProof)
}
