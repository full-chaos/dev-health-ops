package providersync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// TestOpsClickHouseEffects owns the seven destinations emitted by complete
// provider TestOps routes. Every readback is a FINAL point lookup over the
// complete tenant-prefixed natural key and compares the full persisted row.
type TestOpsClickHouseEffects struct {
	Conn  driver.Conn
	Lease providerfoundation.LeaseGuard
}

// GitHubTestsClickHouseEffects remains as the source-compatible name used by
// the already-landed GitHub route. GitLab deliberately reuses the same sink so
// both providers get identical atomic-write and exact-readback semantics.
type GitHubTestsClickHouseEffects = TestOpsClickHouseEffects

func (sink TestOpsClickHouseEffects) valid(ctx context.Context, claim Claim, destination string) error {
	providerOK := claim.Provider == "github" || claim.Provider == "gitlab"
	if ctx == nil || sink.Lease == nil || claim.Validate() != nil || !providerOK || (claim.Dataset != "tests" && claim.Dataset != "cicd") || !githubTestsDestination(destination) {
		return ErrInvalidConfiguration
	}
	return sink.Lease.Assert(ctx)
}

func githubTestsDestination(destination string) bool {
	switch destination {
	case "ci_pipeline_runs", "ci_job_runs", "ci_acceptance_checks", "test_suite_results", "test_case_results", "coverage_snapshots",
		testOpsRunReportCompletenessDestination:
		return true
	default:
		return false
	}
}

func (sink TestOpsClickHouseEffects) WriteEffect(ctx context.Context, claim Claim, effect EffectBatch) error {
	if err := sink.valid(ctx, claim, effect.Destination); err != nil {
		return err
	}
	if sink.Conn == nil {
		return ErrInvalidConfiguration
	}
	switch effect.Destination {
	case "ci_pipeline_runs":
		rows, err := decodeEffectRows[githubTestsPipelineRow](effect)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return sink.Lease.Assert(ctx)
		}
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if err := validateGitHubTestsRow(claim, row.OrgID, row.RepoID, row.RunID, row.LastSynced); err != nil {
				return err
			}
			if err := validateTestOpsProvider(claim, row.Provider); err != nil {
				return err
			}
			if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
				return err
			}
		}
		if err := recordMovedPipelineFinishDays(ctx, sink.Conn, claim.OrgID, rows); err != nil {
			return err
		}
		batch, err := sink.Conn.PrepareBatch(ctx, `INSERT INTO ci_pipeline_runs (org_id,repo_id,run_id,pipeline_name,provider,status,queued_at,started_at,finished_at,duration_seconds,queue_seconds,retry_count,cancel_reason,trigger_source,commit_hash,branch,pr_number,team_id,service_id,last_synced)`)
		if err != nil {
			return err
		}
		defer batch.Abort()
		for _, row := range rows {
			if err := batch.Append(row.OrgID, row.RepoID, row.RunID, row.PipelineName, row.Provider, row.Status, row.QueuedAt, row.StartedAt, row.FinishedAt, row.DurationSeconds, row.QueueSeconds, row.RetryCount, row.CancelReason, row.TriggerSource, row.CommitHash, row.Branch, row.PRNumber, row.TeamID, row.ServiceID, row.LastSynced); err != nil {
				return err
			}
		}
		return sendGitHubTestsBatch(ctx, sink.Lease, batch)
	case "ci_job_runs":
		rows, err := decodeEffectRows[githubTestsJobRow](effect)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return sink.Lease.Assert(ctx)
		}
		batch, err := sink.Conn.PrepareBatch(ctx, `INSERT INTO ci_job_runs (org_id,repo_id,run_id,job_id,job_name,stage,status,started_at,finished_at,duration_seconds,runner_type,retry_attempt,last_synced)`)
		if err != nil {
			return err
		}
		defer batch.Abort()
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if err := validateGitHubTestsRow(claim, row.OrgID, row.RepoID, row.RunID, row.LastSynced); err != nil || row.JobID == "" {
				if err != nil {
					return err
				}
				return ErrInvalidConfiguration
			}
			if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
				return err
			}
			if err := batch.Append(row.OrgID, row.RepoID, row.RunID, row.JobID, row.JobName, row.Stage, row.Status, row.StartedAt, row.FinishedAt, row.DurationSeconds, row.RunnerType, row.RetryAttempt, row.LastSynced); err != nil {
				return err
			}
		}
		return sendGitHubTestsBatch(ctx, sink.Lease, batch)
	case "ci_acceptance_checks":
		rows, err := decodeEffectRows[githubTestsAcceptanceRow](effect)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return sink.Lease.Assert(ctx)
		}
		batch, err := sink.Conn.PrepareBatch(ctx, `INSERT INTO ci_acceptance_checks (org_id,repo_id,run_id,check_key,check_name,provider,requirement,result,rule_version,provenance,target_branch,pr_number,source_url,observed_at,last_synced)`)
		if err != nil {
			return err
		}
		defer batch.Abort()
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if err := validateGitHubTestsRow(claim, row.OrgID, row.RepoID, row.RunID, row.LastSynced); err != nil || row.CheckKey == "" {
				if err != nil {
					return err
				}
				return ErrInvalidConfiguration
			}
			if err := validateTestOpsProvider(claim, row.Provider); err != nil {
				return err
			}
			if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
				return err
			}
			if err := batch.Append(row.OrgID, row.RepoID, row.RunID, row.CheckKey, row.CheckName, row.Provider, row.Requirement, row.Result, row.RuleVersion, row.Provenance, row.TargetBranch, row.PRNumber, row.SourceURL, row.ObservedAt, row.LastSynced); err != nil {
				return err
			}
		}
		return sendGitHubTestsBatch(ctx, sink.Lease, batch)
	case "test_suite_results":
		rows, err := decodeEffectRows[testSuiteResultRow](effect)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return sink.Lease.Assert(ctx)
		}
		batch, err := sink.Conn.PrepareBatch(ctx, `INSERT INTO test_suite_results (org_id,repo_id,run_id,suite_id,suite_name,framework,environment,total_count,passed_count,failed_count,skipped_count,error_count,quarantined_count,retried_count,duration_seconds,started_at,finished_at,team_id,service_id,last_synced,report_slot,run_attempt,legacy_suite_ids,retracted,report_member_path)`)
		if err != nil {
			return err
		}
		defer batch.Abort()
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if err := validateGitHubTestsRow(claim, row.OrgID, row.RepoID, row.RunID, row.LastSynced); err != nil || row.SuiteID == "" {
				if err != nil {
					return err
				}
				return ErrInvalidConfiguration
			}
			if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
				return err
			}
			counts, err := gitHubTestsCounts(row.TotalCount, row.PassedCount, row.FailedCount, row.SkippedCount, row.ErrorCount, row.QuarantinedCount, row.RetriedCount)
			if err != nil {
				return err
			}
			attempt, err := gitHubTestsUint32(row.RunAttempt)
			if err != nil {
				return err
			}
			if err := batch.Append(row.OrgID, row.RepoID, row.RunID, row.SuiteID, row.SuiteName, row.Framework, row.Environment, counts[0], counts[1], counts[2], counts[3], counts[4], counts[5], counts[6], row.DurationSeconds, row.StartedAt, row.FinishedAt, row.TeamID, row.ServiceID, row.LastSynced, row.ReportSlot, attempt, gitHubTestsArray(row.LegacySuiteIDs), row.Retracted, row.ReportMemberPath); err != nil {
				return err
			}
		}
		return sendGitHubTestsBatch(ctx, sink.Lease, batch)
	case "test_case_results":
		rows, err := decodeEffectRows[testCaseResultRow](effect)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return sink.Lease.Assert(ctx)
		}
		batch, err := sink.Conn.PrepareBatch(ctx, `INSERT INTO test_case_results (org_id,repo_id,run_id,suite_id,case_id,case_name,class_name,status,duration_seconds,retry_attempt,failure_message,failure_type,stack_trace,is_quarantined,last_synced,retracted)`)
		if err != nil {
			return err
		}
		defer batch.Abort()
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if err := validateGitHubTestsRow(claim, row.OrgID, row.RepoID, row.RunID, row.LastSynced); err != nil || row.SuiteID == "" || row.CaseID == "" {
				if err != nil {
					return err
				}
				return ErrInvalidConfiguration
			}
			if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
				return err
			}
			retry, err := gitHubTestsUint32(row.RetryAttempt)
			if err != nil {
				return err
			}
			if err := batch.Append(row.OrgID, row.RepoID, row.RunID, row.SuiteID, row.CaseID, row.CaseName, row.ClassName, row.Status, row.DurationSeconds, retry, row.FailureMessage, row.FailureType, row.StackTrace, row.IsQuarantined, row.LastSynced, row.Retracted); err != nil {
				return err
			}
		}
		return sendGitHubTestsBatch(ctx, sink.Lease, batch)
	case "coverage_snapshots":
		rows, err := decodeEffectRows[coverageSnapshotRow](effect)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return sink.Lease.Assert(ctx)
		}
		batch, err := sink.Conn.PrepareBatch(ctx, `INSERT INTO coverage_snapshots (org_id,repo_id,run_id,snapshot_id,report_format,lines_total,lines_covered,line_coverage_pct,branches_total,branches_covered,branch_coverage_pct,functions_total,functions_covered,commit_hash,branch,pr_number,team_id,service_id,last_synced,report_slot,run_attempt,legacy_snapshot_ids)`)
		if err != nil {
			return err
		}
		defer batch.Abort()
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if err := validateGitHubTestsRow(claim, row.OrgID, row.RepoID, row.RunID, row.LastSynced); err != nil || row.SnapshotID == "" {
				if err != nil {
					return err
				}
				return ErrInvalidConfiguration
			}
			if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
				return err
			}
			linesTotal, err := gitHubTestsNullableUint32(row.LinesTotal)
			if err != nil {
				return err
			}
			linesCovered, err := gitHubTestsNullableUint32(row.LinesCovered)
			if err != nil {
				return err
			}
			branchesTotal, err := gitHubTestsNullableUint32(row.BranchesTotal)
			if err != nil {
				return err
			}
			branchesCovered, err := gitHubTestsNullableUint32(row.BranchesCovered)
			if err != nil {
				return err
			}
			functionsTotal, err := gitHubTestsNullableUint32(row.FunctionsTotal)
			if err != nil {
				return err
			}
			functionsCovered, err := gitHubTestsNullableUint32(row.FunctionsCovered)
			if err != nil {
				return err
			}
			prNumber, err := gitHubTestsNullableUint32(row.PRNumber)
			if err != nil {
				return err
			}
			attempt, err := gitHubTestsUint32(row.RunAttempt)
			if err != nil {
				return err
			}
			if err := batch.Append(row.OrgID, row.RepoID, row.RunID, row.SnapshotID, row.ReportFormat, linesTotal, linesCovered, row.LineCoveragePct, branchesTotal, branchesCovered, row.BranchCoveragePct, functionsTotal, functionsCovered, row.CommitHash, row.Branch, prNumber, row.TeamID, row.ServiceID, row.LastSynced, row.ReportSlot, attempt, gitHubTestsArray(row.LegacySnapshotIDs)); err != nil {
				return err
			}
		}
		return sendGitHubTestsBatch(ctx, sink.Lease, batch)
	case testOpsRunReportCompletenessDestination:
		rows, err := decodeEffectRows[testOpsRunReportCompletenessRow](effect)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return sink.Lease.Assert(ctx)
		}
		batch, err := sink.Conn.PrepareBatch(ctx, `INSERT INTO testops_run_report_completeness (org_id,repo_id,run_id,run_attempt,provider,complete,reasons,reports_expected,reports_admitted,last_synced,verdict_version)`)
		if err != nil {
			return err
		}
		defer batch.Abort()
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if err := validateTestOpsRunReportCompletenessRow(claim, row); err != nil {
				return err
			}
			if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
				return err
			}
			attempt, err := gitHubTestsUint32(row.RunAttempt)
			if err != nil {
				return err
			}
			expectedReports, err := gitHubTestsUint32(row.ReportsExpected)
			if err != nil {
				return err
			}
			admittedReports, err := gitHubTestsUint32(row.ReportsAdmitted)
			if err != nil {
				return err
			}
			complete := uint8(0)
			if row.Complete {
				complete = 1
			}
			if err := batch.Append(row.OrgID, row.RepoID, row.RunID, attempt, row.Provider, complete, gitHubTestsArray(row.Reasons), expectedReports, admittedReports, row.LastSynced, row.VerdictVersion); err != nil {
				return err
			}
		}
		return sendGitHubTestsBatch(ctx, sink.Lease, batch)
	}
	return ErrInvalidConfiguration
}

// The natural key of each TestOps row, as the name/value pairs the sink refuses to see twice in one write batch. The sink and the
// chunk split read the same rules (testOpsBatchKeyCollision).
func (row githubTestsPipelineRow) naturalKey() []string {
	return []string{"org_id", row.OrgID, "repo_id", row.RepoID, "run_id", row.RunID}
}

func (row githubTestsJobRow) naturalKey() []string {
	return []string{"org_id", row.OrgID, "repo_id", row.RepoID, "run_id", row.RunID, "job_id", row.JobID}
}

func (row githubTestsAcceptanceRow) naturalKey() []string {
	return []string{"org_id", row.OrgID, "repo_id", row.RepoID, "run_id", row.RunID, "check_key", row.CheckKey}
}

func (row testSuiteResultRow) naturalKey() []string {
	return []string{"org_id", row.OrgID, "repo_id", row.RepoID, "run_id", row.RunID, "suite_id", row.SuiteID}
}

func (row testCaseResultRow) naturalKey() []string {
	return []string{"org_id", row.OrgID, "repo_id", row.RepoID, "run_id", row.RunID, "suite_id", row.SuiteID, "case_id", row.CaseID}
}

func (row coverageSnapshotRow) naturalKey() []string {
	return []string{"org_id", row.OrgID, "repo_id", row.RepoID, "run_id", row.RunID, "snapshot_id", row.SnapshotID}
}

func (row testOpsRunReportCompletenessRow) naturalKey() []string {
	return []string{"org_id", row.OrgID, "repo_id", row.RepoID, "run_id", row.RunID, "run_attempt", fmt.Sprint(row.RunAttempt)}
}

type testOpsKeyedRow interface{ naturalKey() []string }

// recordTestOpsKey records a row's natural key in seen and refuses one already there with the duplicate natural key error.
func recordTestOpsKey(seen map[string]struct{}, destination string, key []string) error {
	values := make([]string, 0, len(key)/2)
	for index := 1; index < len(key); index += 2 {
		values = append(values, key[index])
	}
	if !recordGitHubTestsKey(seen, values...) {
		return duplicateNaturalKeyError(destination, key...)
	}
	return nil
}

// testOpsBatchKeyCollision is the sink's natural-key refusal of one effect as one write batch, without the write: the duplicate natural
// key error of the first repeated key, or nil. A destination with no key rule (git_files and every non-TestOps one) and rows that do not
// decode (the sink refuses those on its own) give nil.
func testOpsBatchKeyCollision(effect EffectBatch) error {
	switch effect.Destination {
	case "ci_pipeline_runs":
		return testOpsKeyCollision[githubTestsPipelineRow](effect)
	case "ci_job_runs":
		return testOpsKeyCollision[githubTestsJobRow](effect)
	case "ci_acceptance_checks":
		return testOpsKeyCollision[githubTestsAcceptanceRow](effect)
	case "test_suite_results":
		return testOpsKeyCollision[testSuiteResultRow](effect)
	case "test_case_results":
		return testOpsKeyCollision[testCaseResultRow](effect)
	case "coverage_snapshots":
		return testOpsKeyCollision[coverageSnapshotRow](effect)
	case testOpsRunReportCompletenessDestination:
		return testOpsKeyCollision[testOpsRunReportCompletenessRow](effect)
	}
	return nil
}

func testOpsKeyCollision[T testOpsKeyedRow](effect EffectBatch) error {
	rows, err := decodeEffectRows[T](effect)
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		if err := recordTestOpsKey(seen, effect.Destination, row.naturalKey()); err != nil {
			return err
		}
	}
	return nil
}

func recordGitHubTestsKey(seen map[string]struct{}, parts ...string) bool {
	key := strings.Join(parts, "\x00")
	if _, exists := seen[key]; exists {
		return false
	}
	seen[key] = struct{}{}
	return true
}

// ErrDuplicateNaturalKey narrows ErrInvalidConfiguration to specifically a
// recordGitHubTestsKey rejection (CHAOS-4392). It exists so
// providerunit.deterministicTerminalCategory can terminalize a batch that
// still hits this rejection on its FIRST attempt instead of burning all 5
// River attempts re-sending the identical colliding batch: this class is
// deterministic by construction (the natural key collides on every retry,
// same as the artifact-oversized/pagination-cap categories beside it), so
// retrying it wastes exactly the same 5x as those did before they got their
// own category. This is defense-in-depth, not the primary fix -- the primary
// fix disambiguates known-deterministic collisions (within-suite duplicate
// test-case names) before they ever reach WriteEffect at all; this sentinel
// only covers a collision this file's callers did not anticipate.
var ErrDuplicateNaturalKey = fmt.Errorf("%w: duplicate natural key", ErrInvalidConfiguration)

// duplicateNaturalKeyError names the destination and the colliding natural
// key on a recordGitHubTestsKey rejection. Before CHAOS-4190 this site
// returned the bare, context-free ErrInvalidConfiguration -- a duplicate
// batch always failed the SAME way whether it was two rows the caller
// re-sent verbatim, an upstream bug producing a genuine collision, or (until
// CHAOS-4190's fix) two distinct artifacts of one run that never should have
// collided at all -- and nothing in the error said which. fields must be
// passed as alternating name/value pairs in the same order recordGitHubTestsKey
// was called with, so the message and the actual dedup key never drift apart.
//
// The returned error also carries a structured DuplicateNaturalKeyDetail
// (CHAOS-4557): before this, the destination/fields only ever reached a
// stdout log line via lifecycleErrorDetail's err.Error() -- lost the moment
// the worker container restarted, with sync_run_units left holding nothing
// but the bare "duplicate_natural_key" category. DuplicateNaturalKeyDetailFrom
// lets a caller persist the same fields durably instead of re-deriving them
// from prose.
func duplicateNaturalKeyError(destination string, fields ...string) error {
	pairs := make([]string, 0, len(fields)/2)
	detailFields := make([]DuplicateNaturalKeyField, 0, len(fields)/2)
	for index := 0; index+1 < len(fields); index += 2 {
		name, value := fields[index], fields[index+1]
		pairs = append(pairs, name+"="+value)
		detailFields = append(detailFields, DuplicateNaturalKeyField{Name: name, Value: value})
	}
	wrapped := fmt.Errorf("%w in %s batch (%s)", ErrDuplicateNaturalKey, destination, strings.Join(pairs, " "))
	return &duplicateNaturalKeyErr{
		error:  wrapped,
		detail: DuplicateNaturalKeyDetail{Table: destination, Fields: detailFields},
	}
}

// DuplicateNaturalKeyField is one ordered name/value pair from a colliding
// natural key (e.g. run_id, suite_id, case_id), in the exact order
// recordGitHubTestsKey was called with.
type DuplicateNaturalKeyField struct {
	Name  string
	Value string
}

// DuplicateNaturalKeyDetail is the structured form of a recordGitHubTestsKey
// rejection: which ClickHouse destination table refused the batch, and the
// exact fields of the natural key that collided.
type DuplicateNaturalKeyDetail struct {
	Table  string
	Fields []DuplicateNaturalKeyField
}

// duplicateNaturalKeyErr pairs the existing formatted error (unchanged
// Error()/errors.Is behavior -- it still unwraps to ErrDuplicateNaturalKey and,
// through that, ErrInvalidConfiguration) with the structured detail a caller
// can extract via DuplicateNaturalKeyDetailFrom without parsing prose.
type duplicateNaturalKeyErr struct {
	error
	detail DuplicateNaturalKeyDetail
}

func (e *duplicateNaturalKeyErr) Unwrap() error { return e.error }

// duplicateNaturalKeyDetailMaxFields and duplicateNaturalKeyDetailMaxFieldLen
// bound what DuplicateNaturalKeyDetailFrom ever returns. Every natural key
// this file's recordGitHubTestsKey call sites build has at most 5 fields, each
// a short id, hash, or UUID -- the bound is defensive against a future call
// site growing the key, so persisting this detail can never carry an
// unbounded payload into Postgres.
const (
	duplicateNaturalKeyDetailMaxFields   = 8
	duplicateNaturalKeyDetailMaxFieldLen = 128
)

// DuplicateNaturalKeyDetailFrom extracts the destination table and colliding
// natural-key fields from an error wrapping ErrDuplicateNaturalKey via
// duplicateNaturalKeyError, bounded so the result is always safe to persist.
// ok is false when err carries no such structured detail (a plain
// ErrDuplicateNaturalKey built elsewhere, or an unrelated error).
func DuplicateNaturalKeyDetailFrom(err error) (table string, fields []DuplicateNaturalKeyField, ok bool) {
	var typed *duplicateNaturalKeyErr
	if !errors.As(err, &typed) {
		return "", nil, false
	}
	table = typed.detail.Table
	if len(table) > duplicateNaturalKeyDetailMaxFieldLen {
		table = table[:duplicateNaturalKeyDetailMaxFieldLen]
	}
	limit := len(typed.detail.Fields)
	if limit > duplicateNaturalKeyDetailMaxFields {
		limit = duplicateNaturalKeyDetailMaxFields
	}
	fields = make([]DuplicateNaturalKeyField, limit)
	for index := 0; index < limit; index++ {
		field := typed.detail.Fields[index]
		if len(field.Value) > duplicateNaturalKeyDetailMaxFieldLen {
			field.Value = field.Value[:duplicateNaturalKeyDetailMaxFieldLen]
		}
		fields[index] = field
	}
	return table, fields, true
}

func gitHubTestsUint32(value int64) (uint32, error) {
	if value < 0 || value > math.MaxUint32 {
		return 0, ErrInvalidConfiguration
	}
	return uint32(value), nil
}

func gitHubTestsNullableUint32(value *int64) (*uint32, error) {
	if value == nil {
		return nil, nil
	}
	converted, err := gitHubTestsUint32(*value)
	if err != nil {
		return nil, err
	}
	return &converted, nil
}

func gitHubTestsCounts(values ...int64) ([7]uint32, error) {
	var result [7]uint32
	if len(values) != len(result) {
		return result, ErrInvalidConfiguration
	}
	for index, value := range values {
		converted, err := gitHubTestsUint32(value)
		if err != nil {
			return result, err
		}
		result[index] = converted
	}
	return result, nil
}

func sendGitHubTestsBatch(ctx context.Context, lease providerfoundation.LeaseGuard, batch driver.Batch) error {
	if err := lease.Assert(ctx); err != nil {
		return err
	}
	return batch.Send()
}

func validateGitHubTestsRow(claim Claim, orgID, repoID, runID string, lastSynced time.Time) error {
	if orgID == "" || orgID != claim.OrgID || repoID == "" || runID == "" || lastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func validateTestOpsProvider(claim Claim, persisted string) error {
	want := ""
	switch claim.Provider {
	case "github":
		want = "github_actions"
	case "gitlab":
		want = "gitlab_ci"
	}
	if want == "" || persisted != want {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func (sink TestOpsClickHouseEffects) InspectEffect(ctx context.Context, claim Claim, effect EffectBatch) (EffectInspection, error) {
	if err := sink.valid(ctx, claim, effect.Destination); err != nil {
		return EffectConflict, err
	}
	if sink.Conn == nil {
		return EffectConflict, ErrInvalidConfiguration
	}
	switch effect.Destination {
	case "ci_pipeline_runs":
		rows, err := decodeEffectRows[githubTestsPipelineRow](effect)
		if err != nil {
			return EffectConflict, err
		}
		return inspectTestOpsRowsByLastSynced(rows, func(expected githubTestsPipelineRow) (githubTestsPipelineRow, bool, error) {
			actual := githubTestsPipelineRow{}
			if err := validateTestOpsProvider(claim, expected.Provider); err != nil {
				return actual, false, err
			}
			found, err := queryGitHubTestsRow(ctx, sink.Conn, `SELECT org_id,repo_id,run_id,pipeline_name,provider,status,queued_at,started_at,finished_at,duration_seconds,queue_seconds,retry_count,cancel_reason,trigger_source,commit_hash,branch,pr_number,team_id,service_id,last_synced FROM ci_pipeline_runs FINAL WHERE org_id=? AND repo_id=? AND run_id=?`, []any{expected.OrgID, expected.RepoID, expected.RunID}, &actual.OrgID, &actual.RepoID, &actual.RunID, &actual.PipelineName, &actual.Provider, &actual.Status, &actual.QueuedAt, &actual.StartedAt, &actual.FinishedAt, &actual.DurationSeconds, &actual.QueueSeconds, &actual.RetryCount, &actual.CancelReason, &actual.TriggerSource, &actual.CommitHash, &actual.Branch, &actual.PRNumber, &actual.TeamID, &actual.ServiceID, &actual.LastSynced)
			return actual, found, err
		})
	case "ci_job_runs":
		rows, err := decodeEffectRows[githubTestsJobRow](effect)
		if err != nil {
			return EffectConflict, err
		}
		return inspectTestOpsRowsByLastSynced(rows, func(expected githubTestsJobRow) (githubTestsJobRow, bool, error) {
			actual := githubTestsJobRow{}
			found, err := queryGitHubTestsRow(ctx, sink.Conn, `SELECT org_id,repo_id,run_id,job_id,job_name,stage,status,started_at,finished_at,duration_seconds,runner_type,retry_attempt,last_synced FROM ci_job_runs FINAL WHERE org_id=? AND repo_id=? AND run_id=? AND job_id=?`, []any{expected.OrgID, expected.RepoID, expected.RunID, expected.JobID}, &actual.OrgID, &actual.RepoID, &actual.RunID, &actual.JobID, &actual.JobName, &actual.Stage, &actual.Status, &actual.StartedAt, &actual.FinishedAt, &actual.DurationSeconds, &actual.RunnerType, &actual.RetryAttempt, &actual.LastSynced)
			return actual, found, err
		})
	case "ci_acceptance_checks":
		rows, err := decodeEffectRows[githubTestsAcceptanceRow](effect)
		if err != nil {
			return EffectConflict, err
		}
		return inspectTestOpsRowsByLastSynced(rows, func(expected githubTestsAcceptanceRow) (githubTestsAcceptanceRow, bool, error) {
			actual := githubTestsAcceptanceRow{}
			if err := validateTestOpsProvider(claim, expected.Provider); err != nil {
				return actual, false, err
			}
			found, err := queryGitHubTestsRow(ctx, sink.Conn, `SELECT org_id,repo_id,run_id,check_key,check_name,provider,requirement,result,rule_version,provenance,target_branch,pr_number,source_url,observed_at,last_synced FROM ci_acceptance_checks FINAL WHERE org_id=? AND repo_id=? AND run_id=? AND check_key=?`, []any{expected.OrgID, expected.RepoID, expected.RunID, expected.CheckKey}, &actual.OrgID, &actual.RepoID, &actual.RunID, &actual.CheckKey, &actual.CheckName, &actual.Provider, &actual.Requirement, &actual.Result, &actual.RuleVersion, &actual.Provenance, &actual.TargetBranch, &actual.PRNumber, &actual.SourceURL, &actual.ObservedAt, &actual.LastSynced)
			return actual, found, err
		})
	case "test_suite_results":
		rows, err := decodeEffectRows[testSuiteResultRow](effect)
		if err != nil {
			return EffectConflict, err
		}
		return inspectTestOpsRowsByLastSynced(rows, func(expected testSuiteResultRow) (testSuiteResultRow, bool, error) {
			actual := testSuiteResultRow{}
			found, err := queryGitHubTestsRow(ctx, sink.Conn, `SELECT org_id,repo_id,run_id,suite_id,suite_name,framework,environment,toInt64(total_count),toInt64(passed_count),toInt64(failed_count),toInt64(skipped_count),toInt64(error_count),toInt64(quarantined_count),toInt64(retried_count),duration_seconds,started_at,finished_at,team_id,service_id,last_synced,toString(report_slot),toInt64(run_attempt),legacy_suite_ids,retracted != 0,report_member_path FROM test_suite_results FINAL WHERE org_id=? AND repo_id=? AND run_id=? AND suite_id=?`, []any{expected.OrgID, expected.RepoID, expected.RunID, expected.SuiteID}, &actual.OrgID, &actual.RepoID, &actual.RunID, &actual.SuiteID, &actual.SuiteName, &actual.Framework, &actual.Environment, &actual.TotalCount, &actual.PassedCount, &actual.FailedCount, &actual.SkippedCount, &actual.ErrorCount, &actual.QuarantinedCount, &actual.RetriedCount, &actual.DurationSeconds, &actual.StartedAt, &actual.FinishedAt, &actual.TeamID, &actual.ServiceID, &actual.LastSynced, &actual.ReportSlot, &actual.RunAttempt, &actual.LegacySuiteIDs, &actual.Retracted, &actual.ReportMemberPath)
			return actual, found, err
		})
	case "test_case_results":
		rows, err := decodeEffectRows[testCaseResultRow](effect)
		if err != nil {
			return EffectConflict, err
		}
		return inspectTestOpsRowsByLastSynced(rows, func(expected testCaseResultRow) (testCaseResultRow, bool, error) {
			actual := testCaseResultRow{}
			found, err := queryGitHubTestsRow(ctx, sink.Conn, `SELECT org_id,repo_id,run_id,suite_id,case_id,case_name,class_name,status,duration_seconds,toInt64(retry_attempt),failure_message,failure_type,stack_trace,is_quarantined != 0,last_synced,retracted != 0 FROM test_case_results FINAL WHERE org_id=? AND repo_id=? AND run_id=? AND suite_id=? AND case_id=?`, []any{expected.OrgID, expected.RepoID, expected.RunID, expected.SuiteID, expected.CaseID}, &actual.OrgID, &actual.RepoID, &actual.RunID, &actual.SuiteID, &actual.CaseID, &actual.CaseName, &actual.ClassName, &actual.Status, &actual.DurationSeconds, &actual.RetryAttempt, &actual.FailureMessage, &actual.FailureType, &actual.StackTrace, &actual.IsQuarantined, &actual.LastSynced, &actual.Retracted)
			return actual, found, err
		})
	case "coverage_snapshots":
		rows, err := decodeEffectRows[coverageSnapshotRow](effect)
		if err != nil {
			return EffectConflict, err
		}
		return inspectTestOpsRowsByLastSynced(rows, func(expected coverageSnapshotRow) (coverageSnapshotRow, bool, error) {
			actual := coverageSnapshotRow{}
			found, err := queryGitHubTestsRow(ctx, sink.Conn, `SELECT org_id,repo_id,run_id,snapshot_id,report_format,CAST(lines_total,'Nullable(Int64)'),CAST(lines_covered,'Nullable(Int64)'),line_coverage_pct,CAST(branches_total,'Nullable(Int64)'),CAST(branches_covered,'Nullable(Int64)'),branch_coverage_pct,CAST(functions_total,'Nullable(Int64)'),CAST(functions_covered,'Nullable(Int64)'),commit_hash,branch,CAST(pr_number,'Nullable(Int64)'),team_id,service_id,last_synced,toString(report_slot),toInt64(run_attempt),legacy_snapshot_ids FROM coverage_snapshots FINAL WHERE org_id=? AND repo_id=? AND run_id=? AND snapshot_id=?`, []any{expected.OrgID, expected.RepoID, expected.RunID, expected.SnapshotID}, &actual.OrgID, &actual.RepoID, &actual.RunID, &actual.SnapshotID, &actual.ReportFormat, &actual.LinesTotal, &actual.LinesCovered, &actual.LineCoveragePct, &actual.BranchesTotal, &actual.BranchesCovered, &actual.BranchCoveragePct, &actual.FunctionsTotal, &actual.FunctionsCovered, &actual.CommitHash, &actual.Branch, &actual.PRNumber, &actual.TeamID, &actual.ServiceID, &actual.LastSynced, &actual.ReportSlot, &actual.RunAttempt, &actual.LegacySnapshotIDs)
			return actual, found, err
		})
	case testOpsRunReportCompletenessDestination:
		rows, err := decodeEffectRows[testOpsRunReportCompletenessRow](effect)
		if err != nil {
			return EffectConflict, err
		}
		return inspectTestOpsRunReportCompleteness(rows, func(expected testOpsRunReportCompletenessRow) (testOpsRunReportCompletenessRow, bool, error) {
			actual := testOpsRunReportCompletenessRow{}
			if err := validateTestOpsRunReportCompletenessRow(claim, expected); err != nil {
				return actual, false, err
			}
			found, err := queryGitHubTestsRow(ctx, sink.Conn, `SELECT org_id,toString(repo_id),run_id,toInt64(run_attempt),toString(provider),complete != 0,CAST(reasons, 'Array(String)'),toInt64(reports_expected),toInt64(reports_admitted),last_synced,verdict_version FROM testops_run_report_completeness FINAL WHERE org_id=? AND repo_id=? AND run_id=? AND run_attempt=?`, []any{expected.OrgID, expected.RepoID, expected.RunID, expected.RunAttempt}, &actual.OrgID, &actual.RepoID, &actual.RunID, &actual.RunAttempt, &actual.Provider, &actual.Complete, &actual.Reasons, &actual.ReportsExpected, &actual.ReportsAdmitted, &actual.LastSynced, &actual.VerdictVersion)
			return actual, found, err
		})
	default:
		return EffectConflict, ErrInvalidConfiguration
	}
}

// validateTestOpsRunReportCompletenessRow is the one row check of the write and the readback: a row the write refuses is never
// settled by a readback.
func validateTestOpsRunReportCompletenessRow(claim Claim, row testOpsRunReportCompletenessRow) error {
	if err := validateGitHubTestsRow(claim, row.OrgID, row.RepoID, row.RunID, row.LastSynced); err != nil {
		return err
	}
	if err := validateTestOpsProvider(claim, row.Provider); err != nil {
		return err
	}
	if !validTestOpsRunReportCompletenessRow(row) {
		return ErrInvalidConfiguration
	}
	return nil
}

// inspectTestOpsRunReportCompleteness is inspectGitHubTestsRows read through the table's version. FINAL returns the row of the
// highest verdict_version of a key. A higher stored version outranks the expected row by design (a complete verdict, or a newer
// walk): the expected row would never be the one FINAL returns, so its write is settled (exact). A lower stored version means the
// expected row is not stored (absent). Only the same version with other content is a conflict.
func inspectTestOpsRunReportCompleteness(
	expected []testOpsRunReportCompletenessRow,
	load func(testOpsRunReportCompletenessRow) (testOpsRunReportCompletenessRow, bool, error),
) (EffectInspection, error) {
	return inspectGitHubTestsRows(expected, func(want testOpsRunReportCompletenessRow) (testOpsRunReportCompletenessRow, bool, error) {
		actual, found, err := load(want)
		switch {
		case err != nil || !found:
			return actual, found, err
		case actual.VerdictVersion > want.VerdictVersion:
			return want, true, nil
		case actual.VerdictVersion < want.VerdictVersion:
			return actual, false, nil
		}
		return actual, true, nil
	})
}

// gitHubTestsArray is ids as an Array(String) value: a row without ids writes [].
func gitHubTestsArray(ids []string) []string {
	if ids == nil {
		return []string{}
	}
	return ids
}

func queryGitHubTestsRow(ctx context.Context, conn driver.Conn, query string, args []any, dest ...any) (bool, error) {
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return false, rows.Err()
	}
	if err := rows.Scan(dest...); err != nil {
		return false, err
	}
	if rows.Next() {
		return false, ErrInvalidConfiguration
	}
	return true, rows.Err()
}

// testOpsLastSyncedRow is a row of the six TestOps tables whose ReplacingMergeTree version is last_synced. A unit stamps every
// row with its normalizedAt, which the durable chunk sidecar fixes for every attempt, so a replay writes the same version.
type testOpsLastSyncedRow interface {
	githubTestsPipelineRow | githubTestsJobRow | githubTestsAcceptanceRow | testSuiteResultRow | testCaseResultRow | coverageSnapshotRow
}

func testOpsRowLastSynced(row any) time.Time {
	switch typed := row.(type) {
	case githubTestsPipelineRow:
		return typed.LastSynced
	case githubTestsJobRow:
		return typed.LastSynced
	case githubTestsAcceptanceRow:
		return typed.LastSynced
	case testSuiteResultRow:
		return typed.LastSynced
	case testCaseResultRow:
		return typed.LastSynced
	case coverageSnapshotRow:
		return typed.LastSynced
	}
	return time.Time{}
}

// inspectTestOpsRowsByLastSynced decides each key by the stored version (CHAOS-14412), as inspectTestOpsRunReportCompleteness
// does by verdict_version, then the batch. A stored OLDER version means the batch never landed (a re-sync over an earlier sync):
// absent. A stored NEWER version outranks the batch row, which FINAL can never return: settled. Only the SAME version compares
// the row, and a difference is a conflict. Any conflicting key makes the batch a conflict; else any absent key makes it absent
// (a replay of the batch is safe: it writes the same version again); else it is exact.
func inspectTestOpsRowsByLastSynced[T testOpsLastSyncedRow](expected []T, load func(T) (T, bool, error)) (EffectInspection, error) {
	if len(expected) == 0 {
		return EffectAbsent, nil
	}
	absent := false
	for _, want := range expected {
		actual, found, err := load(want)
		if err != nil {
			return EffectConflict, err
		}
		if !found {
			absent = true
			continue
		}
		stored, batch := testOpsRowLastSynced(actual), testOpsRowLastSynced(want)
		switch {
		case stored.Before(batch):
			absent = true
		case stored.After(batch):
		default:
			wantJSON, _ := json.Marshal(want)
			actualJSON, _ := json.Marshal(actual)
			if string(wantJSON) != string(actualJSON) {
				return EffectConflict, nil
			}
		}
	}
	if absent {
		return EffectAbsent, nil
	}
	return EffectExact, nil
}

func inspectGitHubTestsRows[T any](expected []T, load func(T) (T, bool, error)) (EffectInspection, error) {
	if len(expected) == 0 {
		return EffectAbsent, nil
	}
	exact, absent := 0, 0
	for _, want := range expected {
		actual, found, err := load(want)
		if err != nil {
			return EffectConflict, err
		}
		if !found {
			absent++
			continue
		}
		wantJSON, _ := json.Marshal(want)
		actualJSON, _ := json.Marshal(actual)
		if string(wantJSON) != string(actualJSON) {
			return EffectConflict, nil
		}
		exact++
	}
	if exact == len(expected) {
		return EffectExact, nil
	}
	if absent == len(expected) {
		return EffectAbsent, nil
	}
	return EffectConflict, nil
}

var _ EffectSink = TestOpsClickHouseEffects{}
var _ EffectReadback = TestOpsClickHouseEffects{}
