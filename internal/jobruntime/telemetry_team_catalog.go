package jobruntime

import (
	"errors"
	"slices"
	"sort"
	"strings"
)

// TeamRepoOwnershipDerivationOutcome is the bounded result of one
// sync.team_repo_ownership_derivation worker run (CHAOS-4365 item 1b).
// "no_signal" names an org whose team_project_ownership/linkage rows exist
// but genuinely produced nothing (every reached repo was a full tie, or
// matched no repo-bearing item) -- the designed-empty case, not a failure.
// "unchanged" (CHAOS-8148) is the OTHER written==0 case with inputs ready:
// the run DERIVED facts and every one of them is already carried, unchanged,
// by an open row, so nothing was written (the steady state: the derivation
// does not re-write an unchanged fact). It is NOT "no_signal": that label
// means the run derived nothing at all. Before this label both read as
// no_signal and a quiet table could not be told from a broken derivation.
// "inputs_not_ready" (team-lead ruling, codex finding #4, 2026-08-28) is a
// DIFFERENT zero-row case: this org has zero team_project_ownership rows,
// or zero linkage rows of any kind (work_items, work_item_dependencies,
// work_graph_issue_pr) -- the first-sync gap this producer's deliberately
// unsequenced Fanout publish (no prerequisite completion key, same as
// team-autoimport, see native_post_sync.go's publishTeamRepoOwnershipDerivation)
// can hit when its sibling producers (team-autoimport's async Python
// bridge, the workgraph builder) have not landed their own writes for this
// org yet. It converges on the next qualifying sync (idempotent,
// re-triggered by every sync with git||hasWorkItems) -- observable here so
// a persistently high inputs_not_ready rate for one org is diagnosable,
// rather than sequenced against those other producers' own completion.
// "error" is a genuine ClickHouse read/write failure the worker's own
// retry/backoff will re-attempt.
// "route_missing" (team-lead ruling, 2026-08-28: "non-fatal != silent") is a
// DISTINCT failure surfaced from the PUBLISH side, not the worker side: the
// Fanout's sibling writer (native_post_sync.go's
// publishTeamRepoOwnershipDerivation) swallows a deterministic outbox
// rejection (worker_job_routes has no row for this kind, or the row is
// paused -- exactly the CHAOS-4365 item 1b deploy-ordering gap: migration
// 0115 must land before/with the worker image, or every publish attempt
// hits this) so the rest of the fanout's handoffs are never taken down with
// it (CHAOS-3946) -- but a swallowed rejection must never also be a SILENT
// one. This outcome, plus an ERROR-level slog line
// (PostSyncTeamRepoOwnershipDerivationFailedMessage), makes a persistently
// missing/paused route visible instead of indistinguishable from a
// healthy no-op.
// "rows_retracted" (team-lead ruling, 2026-08-28, codex R3 finding: "removed
// ownership remains authorized indefinitely") is observed SEPARATELY from
// the primary outcome above whenever a run closes out one or more prior
// inferred (team, repo) claims absent from its new derivation -- a run can
// both retract stale claims and write fresh ones (or error afterward), and
// neither fact should shadow the other in telemetry.
type TeamRepoOwnershipDerivationOutcome string

const (
	TeamRepoOwnershipDerivationOutcomeRowsWritten    TeamRepoOwnershipDerivationOutcome = "rows_written"
	TeamRepoOwnershipDerivationOutcomeNoSignal       TeamRepoOwnershipDerivationOutcome = "no_signal"
	TeamRepoOwnershipDerivationOutcomeUnchanged      TeamRepoOwnershipDerivationOutcome = "unchanged"
	TeamRepoOwnershipDerivationOutcomeInputsNotReady TeamRepoOwnershipDerivationOutcome = "inputs_not_ready"
	TeamRepoOwnershipDerivationOutcomeError          TeamRepoOwnershipDerivationOutcome = "error"
	TeamRepoOwnershipDerivationOutcomeRouteMissing   TeamRepoOwnershipDerivationOutcome = "route_missing"
	TeamRepoOwnershipDerivationOutcomeRowsRetracted  TeamRepoOwnershipDerivationOutcome = "rows_retracted"
)

func teamRepoOwnershipDerivationOutcomes() []TeamRepoOwnershipDerivationOutcome {
	return []TeamRepoOwnershipDerivationOutcome{
		TeamRepoOwnershipDerivationOutcomeRowsWritten,
		TeamRepoOwnershipDerivationOutcomeNoSignal,
		TeamRepoOwnershipDerivationOutcomeUnchanged,
		TeamRepoOwnershipDerivationOutcomeInputsNotReady,
		TeamRepoOwnershipDerivationOutcomeError,
		TeamRepoOwnershipDerivationOutcomeRouteMissing,
		TeamRepoOwnershipDerivationOutcomeRowsRetracted,
	}
}

// TeamRepoOwnershipResolutionArm identifies which identity resolved a
// derived team_repo_ownership row (CHAOS-4458 part (b)): the pre-existing
// direct project_id join (every provider), or the linear_team_key join added
// because a Linear-only org's team_project_ownership rows are keyed
// "{org_id}:linear:{team_key}" while work_items.project_id for a Linear item
// carries the raw Linear Project UUID -- a disjoint id space by design
// (providersync/team_repo_ownership_derivation.go's TeamRepoOwnershipWorkItem
// doc comment has the full trace). Mirrors providersync's own
// TeamRepoOwnershipResolutionArm* string constants as a distinct type here
// since jobruntime must not import providersync.
type TeamRepoOwnershipResolutionArm string

const (
	TeamRepoOwnershipResolutionArmProjectID     TeamRepoOwnershipResolutionArm = "project_id"
	TeamRepoOwnershipResolutionArmLinearTeamKey TeamRepoOwnershipResolutionArm = "linear_team_key"
)

func teamRepoOwnershipResolutionArms() []TeamRepoOwnershipResolutionArm {
	return []TeamRepoOwnershipResolutionArm{
		TeamRepoOwnershipResolutionArmProjectID,
		TeamRepoOwnershipResolutionArmLinearTeamKey,
	}
}

// TeamCatalogEntryPoint names which of the two team-autoimport dispatch
// paths a call took (they are NOT equivalent -- see
// nativeTeamAutoimportDispatcher's doc comment,
// internal/workerservice/team_catalog_clients.go): reference discovery
// mirrors Python's old selection-blind run_team_autoimport_strict, post_sync
// mirrors the selection-gated run_team_autoimport.
type TeamCatalogEntryPoint string

const (
	TeamCatalogEntryPointReferenceDiscovery TeamCatalogEntryPoint = "reference_discovery"
	TeamCatalogEntryPointPostSync           TeamCatalogEntryPoint = "post_sync"
)

func teamCatalogEntryPoints() []TeamCatalogEntryPoint {
	return []TeamCatalogEntryPoint{TeamCatalogEntryPointReferenceDiscovery, TeamCatalogEntryPointPostSync}
}

// TeamCatalogOutcome is the bounded dispatch result for one (provider,
// entry point) call: "native" ran a registered Go collector; "bridge" is
// retired (kept defined for historical metric-label continuity only -- both
// team-catalog dispatch seams, reference-discovery and post-sync, have no
// Python bridge left to fall through to at all, so nothing produces this
// value any more); "skipped" is the post_sync-only case of a native
// provider whose org has every per-category import selection
// (teams/projects/members) off -- nothing to import, so the collector never
// ran; "native_failed_nonfatal" is the post_sync-only case of a native
// collector call that returned an error -- mirroring Python's non-strict
// run_team_autoimport, which catches every populator exception and returns
// a zero summary rather than failing the job (the strict reference-
// discovery seam never uses this value; it propagates the error instead,
// same as run_team_autoimport_strict); "not_import_capable" is a provider
// with no registered native collector AND no import capability at all
// (e.g. atlassian/pagerduty) -- both seams report a clean no-op directly
// for these, mirroring team_autoimport.py's old _provider_capability no-op
// (see TeamCatalogDiscoveryExecutor.Discover and
// nativeTeamAutoimportDispatcher.TeamAutoImport).
type TeamCatalogOutcome string

const (
	TeamCatalogOutcomeNative               TeamCatalogOutcome = "native"
	TeamCatalogOutcomeBridge               TeamCatalogOutcome = "bridge"
	TeamCatalogOutcomeSkipped              TeamCatalogOutcome = "skipped"
	TeamCatalogOutcomeNativeFailedNonfatal TeamCatalogOutcome = "native_failed_nonfatal"
	// TeamCatalogOutcomeRosterPreservationFailed (team-lead ruling,
	// 2026-08-28) names a successful collection call that nonetheless
	// reported TeamCatalogResult.RosterPreservationFailed: the existing-
	// manual_members pre-read (CHAOS-4446; no writer makes one since
	// CHAOS-14081 keeps the roster inside the insert)
	// failed and the collector chose to continue rather than hard-fail the
	// whole write. No collector does this today -- Linear's always
	// hard-fails instead, surfacing as native_failed_nonfatal/a propagated
	// error -- but the outcome exists so a future collector's choice to
	// soft-fail that one step is never silently indistinguishable from a
	// clean run.
	TeamCatalogOutcomeRosterPreservationFailed TeamCatalogOutcome = "roster_preservation_failed"
	// TeamCatalogOutcomeCollectorSkipped (codex review finding, CHAOS-4432,
	// 2026-08-28) is DISTINCT from TeamCatalogOutcomeSkipped: that value
	// means every CHAOS-4323 selection was off and neither the collector
	// nor the bridge ever ran. This value means the collector itself WAS
	// called, resolved credentials, attempted its walk, and then chose to
	// report a clean, successful zero result (TeamCatalogResult.Skipped)
	// rather than an error -- e.g. GitLab's non-strict walk-failure Python
	// parity (a root/subgroups/per-group-projects/native-projects fetch
	// failed). Conflating the two into one "skipped" outcome would make
	// dev_health_team_catalog_dispatch_total unable to distinguish "this
	// org has nothing configured, working as intended" from "this
	// provider's fetch is failing and needs attention" -- exactly the
	// signal an operator/alert needs.
	TeamCatalogOutcomeCollectorSkipped TeamCatalogOutcome = "collector_skipped"
	// TeamCatalogOutcomeNotImportCapable names either team-catalog dispatch
	// seam's own no-op: a provider absent from its native-collector map that
	// also has no real import capability (every provider that ever does --
	// linear/github/gitlab/jira -- is registered as of the jira collector
	// closing that set out). Distinct from the retired TeamCatalogOutcomeBridge
	// (a genuine fall-through to a live Python path) -- there is no such
	// path left for either seam to fall through to.
	TeamCatalogOutcomeNotImportCapable TeamCatalogOutcome = "not_import_capable"
	// TeamCatalogOutcomeRateLimitDeferred: the post-sync collection was rate limited (a classified rate_limited
	// provider answer) and the job is snoozed to read the catalog again, inside its episode (CHAOS-14581).
	TeamCatalogOutcomeRateLimitDeferred TeamCatalogOutcome = "rate_limit_deferred"
	// TeamCatalogOutcomeTurnLost: the post-sync collection lost its per-(org, provider) turn while it ran
	// (providersync.ErrTeamCatalogTurnLost). Still nonfatal; counted apart from native_failed_nonfatal so a lost turn is
	// not mixed with provider errors.
	TeamCatalogOutcomeTurnLost TeamCatalogOutcome = "turn_lost"
	// TeamCatalogOutcomeTurnNotAcquired: the post-sync collection could not take its turn (a lease wait timeout or
	// failure, providersync.ErrTeamCatalogTurnNotAcquired). Still nonfatal.
	TeamCatalogOutcomeTurnNotAcquired TeamCatalogOutcome = "turn_not_acquired"
)

func teamCatalogOutcomes() []TeamCatalogOutcome {
	return []TeamCatalogOutcome{
		TeamCatalogOutcomeNative, TeamCatalogOutcomeBridge, TeamCatalogOutcomeSkipped,
		TeamCatalogOutcomeNativeFailedNonfatal, TeamCatalogOutcomeRosterPreservationFailed,
		TeamCatalogOutcomeCollectorSkipped, TeamCatalogOutcomeNotImportCapable, TeamCatalogOutcomeRateLimitDeferred,
		TeamCatalogOutcomeTurnLost, TeamCatalogOutcomeTurnNotAcquired,
	}
}

// TeamCatalogTable is the bounded destination-table set a native team-catalog
// collector writes to (CHAOS-4431): the five reference-catalog tables plus
// the `members` table the Linear collector writes alongside `teams`.
type TeamCatalogTable string

const (
	TeamCatalogTableTeams                TeamCatalogTable = "teams"
	TeamCatalogTableMembers              TeamCatalogTable = "members"
	TeamCatalogTableTeamMemberships      TeamCatalogTable = "team_memberships"
	TeamCatalogTableProjects             TeamCatalogTable = "projects"
	TeamCatalogTableTeamProjectOwnership TeamCatalogTable = "team_project_ownership"
	// TeamCatalogTableTeamRepoOwnership is GitHub's destination table --
	// DISTINCT from TeamCatalogTableTeamProjectOwnership (team-lead ruling,
	// 2026-08-28): TeamCatalogResult.OwnershipWritten and .RepoOwnershipWritten
	// are separate fields specifically so GitHub's rows are never reported
	// under Linear/GitLab's team_project_ownership label.
	TeamCatalogTableTeamRepoOwnership TeamCatalogTable = "team_repo_ownership"
	// TeamCatalogTableSprints is Linear's (CHAOS-4431 codex review P1) cycle-
	// to-sprint reference discovery -- unconditional reference data, never
	// gated on a CHAOS-4323 selection, reported separately from the other
	// five tables so a dashboard can see sprints kept flowing even on a run
	// where every writable category was off.
	TeamCatalogTableSprints TeamCatalogTable = "sprints"
	// TeamCatalogTableTeamsSkippedPolicy counts teams a call deliberately
	// left untouched because their CHAOS-2622 sync_policy was not the
	// auto-apply default (team-lead ruling, 2026-08-28, codex review
	// findings #3/#6's fail-safe guard, pending the CHAOS-4444-class full
	// drift-aware projector). Reported as a row count, not folded into
	// TeamCatalogTableTeams's written count, so "skipped for policy" is never
	// indistinguishable from "genuinely zero teams this run".
	TeamCatalogTableTeamsSkippedPolicy TeamCatalogTable = "teams_skipped_policy"
	// TeamCatalogTableMembershipsSkippedManualConflict counts
	// team_memberships rows a call deliberately left unwritten because of an
	// active manual membership or manual_attribution_fallbacks conflict
	// (team-lead ruling, 2026-08-28, codex review finding #6's fail-safe
	// guard, pending the CHAOS-4444-class full drift-aware projector).
	TeamCatalogTableMembershipsSkippedManualConflict TeamCatalogTable = "team_memberships_skipped_manual_conflict"
	// TeamCatalogTableTeamsStagedForReview counts distinct teams a call
	// staged (or refreshed) at least one PENDING team_drift_changes row for
	// (CHAOS-4444, the full clickhouse_team_drift_projector.py parity on
	// top of TeamCatalogTableTeamsSkippedPolicy's plain-skip interim
	// guard).
	TeamCatalogTableTeamsStagedForReview TeamCatalogTable = "teams_staged_for_review"
	// TeamCatalogTableMembershipsStagedForReview counts team_memberships
	// rows a call staged (or refreshed) a PENDING identity-drift
	// team_drift_changes row for (CHAOS-4444, the row-level counterpart to
	// TeamCatalogTableTeamsStagedForReview, mirroring
	// TeamCatalogTableMembershipsSkippedManualConflict's granularity).
	TeamCatalogTableMembershipsStagedForReview TeamCatalogTable = "team_memberships_staged_for_review"
	// TeamCatalogTableDriftChangesSuperseded counts team_drift_changes rows
	// (team-level and identity-level combined) a call transitioned to
	// STATUS_SUPERSEDED because a previously-pending diff was replaced by a
	// newer, different diff this run (CHAOS-4444).
	TeamCatalogTableDriftChangesSuperseded TeamCatalogTable = "team_drift_changes_superseded"
	// TeamCatalogTableProjectsWithoutKey (CHAOS-4530, "a team key is not a
	// project key") counts `projects` rows this call wrote with a nil
	// project_key -- a qualified subset of TeamCatalogTableProjects's count,
	// same pattern as TeamCatalogTableTeamsSkippedPolicy. Before CHAOS-4530
	// this was invisible: the Linear collector stamped every project-catalog
	// row's project_key with the owning TEAM's key, so project_key was never
	// actually empty and nothing measured the gap. Now that a real Linear
	// project's ownership/catalog rows deliberately carry no per-project key
	// (Linear has no such concept yet), this makes the resulting "reachable
	// by project_key" gap visible per run instead of requiring a live
	// ClickHouse readback to notice it, and gives a signal for when a future
	// genuine per-project key source should close it.
	TeamCatalogTableProjectsWithoutKey TeamCatalogTable = "projects_without_key"
	// The five team_project_links_* counts are not destination tables: they
	// say what became of the provider's team-to-project link rows
	// (providersync.TeamCatalogResult.ProjectLinksSeen and its skip counts).
	// A run whose "seen" is zero while the provider shows links, or whose
	// skip counts move, is visible here without a store readback.
	TeamCatalogTableProjectLinksSeen               TeamCatalogTable = "team_project_links_seen"
	TeamCatalogTableProjectLinksSkippedNotProject  TeamCatalogTable = "team_project_links_skipped_not_project"
	TeamCatalogTableProjectLinksSkippedNoNativeID  TeamCatalogTable = "team_project_links_skipped_no_native_id"
	TeamCatalogTableProjectLinksSkippedNoKey       TeamCatalogTable = "team_project_links_skipped_no_project_key"
	TeamCatalogTableProjectLinksSkippedUnknownType TeamCatalogTable = "team_project_links_skipped_unknown_type"
	// TeamCatalogTableProjectAsTeamRetired is not a destination table: it
	// counts the rows a Jira run retired of the project-as-team class
	// (providersync.TeamCatalogResult.ProjectAsTeamRetired: team rows set
	// inactive, ownership and membership rows closed). It is observed only by
	// a run that retired a row, so the series is absent until a store held
	// such rows and still after the one run that retires them.
	TeamCatalogTableProjectAsTeamRetired TeamCatalogTable = "project_as_team_retired"
)

func teamCatalogTables() []TeamCatalogTable {
	return []TeamCatalogTable{
		TeamCatalogTableTeams, TeamCatalogTableMembers, TeamCatalogTableTeamMemberships,
		TeamCatalogTableProjects, TeamCatalogTableTeamProjectOwnership, TeamCatalogTableTeamRepoOwnership,
		TeamCatalogTableSprints, TeamCatalogTableTeamsSkippedPolicy, TeamCatalogTableMembershipsSkippedManualConflict,
		TeamCatalogTableTeamsStagedForReview, TeamCatalogTableMembershipsStagedForReview, TeamCatalogTableDriftChangesSuperseded,
		TeamCatalogTableProjectsWithoutKey,
		TeamCatalogTableProjectLinksSeen, TeamCatalogTableProjectLinksSkippedNotProject,
		TeamCatalogTableProjectLinksSkippedNoNativeID, TeamCatalogTableProjectLinksSkippedNoKey,
		TeamCatalogTableProjectLinksSkippedUnknownType,
		TeamCatalogTableProjectAsTeamRetired,
	}
}

// teamCatalogProvider clamps to the same closed, known provider set
// zeroUnitFinalizationProvider already uses, for the same cardinality
// discipline -- an unrecognized value folds into "unknown" rather than
// growing the label set without limit.
func teamCatalogProvider(provider string) string {
	return zeroUnitFinalizationProvider(provider)
}

type teamCatalogDispatchLabels struct {
	Provider   string
	EntryPoint TeamCatalogEntryPoint
	Outcome    TeamCatalogOutcome
}

type teamCatalogRowsLabels struct {
	Provider string
	Table    TeamCatalogTable
}

// ObserveTeamRepoOwnershipDerivation records the outcome of one
// sync.team_repo_ownership_derivation worker run (CHAOS-4365 item 1b).
// rowCount is only observed into the paired histogram on the rows_written
// outcome -- a no_signal or error run has no meaningful row count to bucket.
func (collector *MetricsCollector) ObserveTeamRepoOwnershipDerivation(outcome TeamRepoOwnershipDerivationOutcome, rowCount int) error {
	if !slices.Contains(teamRepoOwnershipDerivationOutcomes(), outcome) {
		return errors.New("team-repo-ownership-derivation outcome is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.teamRepoOwnershipDerivation[outcome]++
	if outcome == TeamRepoOwnershipDerivationOutcomeRowsWritten {
		collector.teamRepoOwnershipDerivationRowCount.observe(float64(rowCount))
	}
	return nil
}

// ObserveTeamRepoOwnershipDerivationResolutionArm records, per
// sync.team_repo_ownership_derivation run, how many written rows came from
// each identity-resolution arm (CHAOS-4458 part (b)): the pre-existing
// direct project_id join, or the linear_team_key join added because Linear's
// team_project_ownership writer and its work-item normalizer disagree on
// what project_id means (team-attribution.md §0.2). count must be >= 0 and
// is called for every registered arm on every run (even 0) so both series
// stay present regardless of which arm (if either) actually produced rows.
func (collector *MetricsCollector) ObserveTeamRepoOwnershipDerivationResolutionArm(arm TeamRepoOwnershipResolutionArm, count int) error {
	if !slices.Contains(teamRepoOwnershipResolutionArms(), arm) {
		return errors.New("team-repo-ownership-derivation resolution arm is not registered")
	}
	if count < 0 {
		return errors.New("team-repo-ownership-derivation resolution arm count cannot be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.teamRepoOwnershipResolutionArm[arm] += uint64(count)
	return nil
}

// ObserveTeamCatalogDispatch records one dispatch decision for CHAOS-4431's
// native/bridge team-catalog split.
func (collector *MetricsCollector) ObserveTeamCatalogDispatch(provider string, entryPoint TeamCatalogEntryPoint, outcome TeamCatalogOutcome) error {
	if !slices.Contains(teamCatalogEntryPoints(), entryPoint) {
		return errors.New("team-catalog entry point is not registered")
	}
	if !slices.Contains(teamCatalogOutcomes(), outcome) {
		return errors.New("team-catalog outcome is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.teamCatalogDispatch[teamCatalogDispatchLabels{
		Provider: teamCatalogProvider(provider), EntryPoint: entryPoint, Outcome: outcome,
	}]++
	return nil
}

// ObserveTeamCatalogRowsWritten records rows a native team-catalog collector
// wrote to one destination table. Only called on the native outcome.
func (collector *MetricsCollector) ObserveTeamCatalogRowsWritten(provider string, table TeamCatalogTable, rowsWritten int) error {
	if !slices.Contains(teamCatalogTables(), table) {
		return errors.New("team-catalog table is not registered")
	}
	if rowsWritten < 0 {
		return errors.New("team-catalog rows written must not be negative")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.teamCatalogRowsWritten[teamCatalogRowsLabels{
		Provider: teamCatalogProvider(provider), Table: table,
	}] += uint64(rowsWritten)
	return nil
}

func (collector *MetricsCollector) writeTeamCatalogDispatch(output *strings.Builder) {
	writeMetadata(output, "dev_health_team_catalog_dispatch_total",
		"CHAOS-4431 team/member/project reference-catalog dispatch decisions, by provider, entry point (reference_discovery|post_sync), and outcome (native|bridge|skipped).",
		"counter")
	keys := make([]teamCatalogDispatchLabels, 0, len(collector.teamCatalogDispatch))
	for key := range collector.teamCatalogDispatch {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(left, right int) bool {
		if keys[left].Provider != keys[right].Provider {
			return keys[left].Provider < keys[right].Provider
		}
		if keys[left].EntryPoint != keys[right].EntryPoint {
			return keys[left].EntryPoint < keys[right].EntryPoint
		}
		return keys[left].Outcome < keys[right].Outcome
	})
	for _, key := range keys {
		writeUintSample(output, "dev_health_team_catalog_dispatch_total", []metricLabel{
			{"provider", key.Provider}, {"entry_point", string(key.EntryPoint)}, {"outcome", string(key.Outcome)},
		}, collector.teamCatalogDispatch[key])
	}
}

func (collector *MetricsCollector) writeTeamCatalogRowsWritten(output *strings.Builder) {
	writeMetadata(output, "dev_health_team_catalog_rows_written_total",
		"Rows a native CHAOS-4431 team-catalog collector wrote, by provider and destination table.",
		"counter")
	keys := make([]teamCatalogRowsLabels, 0, len(collector.teamCatalogRowsWritten))
	for key := range collector.teamCatalogRowsWritten {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(left, right int) bool {
		if keys[left].Provider != keys[right].Provider {
			return keys[left].Provider < keys[right].Provider
		}
		return keys[left].Table < keys[right].Table
	})
	for _, key := range keys {
		writeUintSample(output, "dev_health_team_catalog_rows_written_total", []metricLabel{
			{"provider", key.Provider}, {"table", string(key.Table)},
		}, collector.teamCatalogRowsWritten[key])
	}
}

// writeTeamRepoOwnershipDerivation renders CHAOS-4365 item 1b's per-outcome
// counter and paired rows-written histogram. This call site was missing
// entirely until now: ObserveTeamRepoOwnershipDerivation incremented
// collector.teamRepoOwnershipDerivation and observed
// collector.teamRepoOwnershipDerivationRowCount, but PrometheusText() never
// rendered either -- the data was recorded in memory and never actually
// exported, silently defeating requirement #4 (codex adversarial review,
// 2026-08-28, found during the per-file fork audit rather than by codex
// itself).
func (collector *MetricsCollector) writeTeamRepoOwnershipDerivation(output *strings.Builder) {
	writeMetadata(output, "dev_health_team_repo_ownership_derivation_total", "sync.team_repo_ownership_derivation worker outcomes: rows_written, unchanged (every derived fact already carried by an open row), no_signal (derived nothing, not a failure), or error (CHAOS-4365 item 1b); rows_retracted is observed beside the run's outcome.", "counter")
	for _, outcome := range teamRepoOwnershipDerivationOutcomes() {
		writeUintSample(output, "dev_health_team_repo_ownership_derivation_total",
			[]metricLabel{{"outcome", string(outcome)}}, collector.teamRepoOwnershipDerivation[outcome])
	}
	writeMetadata(output, "dev_health_team_repo_ownership_derivation_row_count", "Rows written by one sync.team_repo_ownership_derivation worker run, observed only on the rows_written outcome.", "histogram")
	writeHistogram(output, "dev_health_team_repo_ownership_derivation_row_count", nil, collector.teamRepoOwnershipDerivationRowCount)
	writeMetadata(output, "dev_health_team_repo_ownership_derivation_resolution_arm_total", "Rows produced per identity-resolution arm across sync.team_repo_ownership_derivation runs: project_id (pre-existing direct join) vs linear_team_key (CHAOS-4458 part (b) -- Linear's team_project_ownership writer keys rows \"{org_id}:linear:{team_key}\" while work_items.project_id for a Linear item is the raw Linear Project UUID, a disjoint id space).", "counter")
	for _, arm := range teamRepoOwnershipResolutionArms() {
		writeUintSample(output, "dev_health_team_repo_ownership_derivation_resolution_arm_total",
			[]metricLabel{{"arm", string(arm)}}, collector.teamRepoOwnershipResolutionArm[arm])
	}
}
