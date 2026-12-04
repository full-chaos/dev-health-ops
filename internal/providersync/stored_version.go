package providersync

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/storedversion"
)

// Stable log event names for provider-sync columns kept by a contract table
// outside the named guards below.
const (
	storedVersionCarriedEvent = "providersync.stored_version.carried_forward"
	storedVersionRefusedEvent = "providersync.stored_version.null_over_value_refused"
)

// pullRequestReviewRegressionRefusedEvent names a successful review
// enrichment that stated an empty review list over a held first review; the
// held first_review_at and both counts are kept as one unit.
const pullRequestReviewRegressionRefusedEvent = "providersync.pull_request.review_regression_refused"

// reviewsLookupField is the source field of the review-derived pull request
// columns: unstated for a row whose review enrichment failed this pass.
const reviewsLookupField = "reviews_lookup"

// org_id is last, mirroring _insert_rows' auto-injection order in
// storage/clickhouse.py (`columns = [*columns, "org_id"]`).
const pullRequestInsert = `
INSERT INTO git_pull_requests (
  repo_id, number, title, body, state, author_name, author_email,
  created_at, merged_at, closed_at, head_branch, base_branch,
  additions, deletions, changed_files, first_review_at, first_comment_at,
  changes_requested_count, reviews_count, comments_count, last_synced,
  source_id, org_id, author_type
)`

const pullRequestReviewInsert = `
INSERT INTO git_pull_request_reviews (
  repo_id, number, review_id, reviewer, state, submitted_at,
  last_synced, source_id, org_id, reviewer_type
)`

func contractColumns(rule storedversion.Rule, names ...string) []storedversion.Column {
	columns := make([]storedversion.Column, 0, len(names))
	for _, name := range names {
		columns = append(columns, storedversion.Column{Name: name, Rule: rule, Fields: []string{name}})
	}
	return columns
}

func joinColumns(groups ...[]storedversion.Column) []storedversion.Column {
	var out []storedversion.Column
	for _, group := range groups {
		out = append(out, group...)
	}
	return out
}

// pullRequestContract is the provider-sync writer's contract table for
// git_pull_requests (github PR-social datasets and gitlab prs share the
// writer). The provider fetch states every column except first_comment_at,
// which no provider pass produces, and the review-derived columns, which are
// unstated when the review enrichment failed. merged_at and first_review_at
// record events that cannot un-happen. The review counts are kept together
// with first_review_at: an enrichment that states an empty review list over a
// held first review keeps all three, so the row never says "first review at
// T, zero reviews".
var pullRequestContract = storedversion.Contract{Writer: "provider_sync", Table: "git_pull_requests", Columns: joinColumns(
	contractColumns(storedversion.Identity, "repo_id", "number"),
	contractColumns(storedversion.Stated, "title", "body", "state", "author_name", "author_email", "created_at"),
	[]storedversion.Column{
		{Name: "merged_at", Rule: storedversion.Stated, Fields: []string{"merged_at"}, Terminal: true},
		{Name: "closed_at", Rule: storedversion.StateCoupled, Fields: []string{"closed_at"}},
	},
	contractColumns(storedversion.Stated, "head_branch", "base_branch", "additions", "deletions", "changed_files"),
	[]storedversion.Column{
		{Name: "first_review_at", Rule: storedversion.Unstated, Fields: []string{reviewsLookupField}, Terminal: true},
		{Name: "first_comment_at", Rule: storedversion.NoField},
		{Name: "changes_requested_count", Rule: storedversion.Unstated, Fields: []string{reviewsLookupField}, With: "first_review_at"},
		{Name: "reviews_count", Rule: storedversion.Unstated, Fields: []string{reviewsLookupField}, With: "first_review_at"},
	},
	contractColumns(storedversion.Stated, "comments_count"),
	contractColumns(storedversion.Writer, "last_synced", "source_id", "org_id"),
	contractColumns(storedversion.Stated, "author_type"),
)}

// pullRequestReviewContract: a review row states every column.
var pullRequestReviewContract = storedversion.Contract{Writer: "provider_sync", Table: "git_pull_request_reviews", Columns: joinColumns(
	contractColumns(storedversion.Identity, "repo_id", "number", "review_id"),
	contractColumns(storedversion.Stated, "reviewer", "state", "submitted_at"),
	contractColumns(storedversion.Writer, "last_synced", "source_id", "org_id"),
	contractColumns(storedversion.Stated, "reviewer_type"),
)}

func pullRequestCarry(row pullRequestRow) map[string]bool {
	return pullRequestContract.Carry(func(field string) bool {
		return field == reviewsLookupField && row.ReviewsLookupFailed
	})
}

// nullable turns a nil pointer into an untyped nil, the form a contract reads
// as a stated null.
func nullableTimePointer(value *time.Time) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableStringPointer(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func pullRequestValues(row pullRequestRow) []any {
	return []any{
		row.RepoID, row.Number, nullableStringPointer(row.Title), nullableStringPointer(row.Body), row.State,
		row.AuthorName, nullableStringPointer(row.AuthorEmail), row.CreatedAt, nullableTimePointer(row.MergedAt),
		nullableTimePointer(row.ClosedAt), nullableStringPointer(row.HeadBranch), nullableStringPointer(row.BaseBranch),
		row.Additions, row.Deletions, row.ChangedFiles, nullableTimePointer(row.FirstReviewAt),
		nullableTimePointer(row.FirstCommentAt), row.ChangesRequestedCount, row.ReviewsCount,
		row.CommentsCount, row.LastSynced, nullableStringPointer(row.SourceID), row.OrgID, row.AuthorType,
	}
}

func heldTime(value any) (*time.Time, error) {
	switch typed := value.(type) {
	case nil:
		return nil, nil
	case time.Time:
		return &typed, nil
	}
	return nil, fmt.Errorf("stored version: %T is not a timestamp", value)
}

func heldCount(value any) (int, error) {
	switch typed := value.(type) {
	case int:
		return typed, nil
	case uint32:
		return int(typed), nil
	}
	return 0, fmt.Errorf("stored version: %T is not a count", value)
}

// setPullRequestKept writes a kept column's value back into the typed row.
func setPullRequestKept(row *pullRequestRow, column string, value any) error {
	var err error
	switch column {
	case "merged_at":
		row.MergedAt, err = heldTime(value)
	case "first_review_at":
		row.FirstReviewAt, err = heldTime(value)
	case "first_comment_at":
		row.FirstCommentAt, err = heldTime(value)
	case "changes_requested_count":
		row.ChangesRequestedCount, err = heldCount(value)
	case "reviews_count":
		row.ReviewsCount, err = heldCount(value)
	default:
		err = fmt.Errorf("stored version: git_pull_requests column %s is not kept", column)
	}
	return err
}

// applyPullRequestContract reads the held version of every row's key and
// rewrites the rows in place as the contract says. WriteEffect and the
// recovery readback's expected rows both go through it, so a guarded write
// reads back exact. A failed read fails the caller.
func applyPullRequestContract(
	ctx context.Context, conn storedversion.Querier, claim Claim, rows []pullRequestRow, log bool,
) error {
	stored := make([]storedversion.Row, len(rows))
	for i, row := range rows {
		stored[i] = storedversion.Row{Values: pullRequestValues(row), Carry: pullRequestCarry(row)}
	}
	outcomes, err := pullRequestContract.Apply(ctx, conn, claim.OrgID, pullRequestInsert, stored)
	if err != nil {
		return err
	}
	positions, err := storedversion.Positions(pullRequestInsert)
	if err != nil {
		return err
	}
	for i := range rows {
		for _, column := range pullRequestContract.Kept() {
			if err := setPullRequestKept(&rows[i], column, stored[i].Values[positions[column]]); err != nil {
				return err
			}
		}
	}
	if log {
		logPullRequestOutcomes(ctx, claim, rows, outcomes)
	}
	return nil
}

// logPullRequestOutcomes keeps the named guard events: a refused null
// merged_at, and review columns carried over a failed enrichment. Every
// other kept column logs under the stored-version events.
func logPullRequestOutcomes(ctx context.Context, claim Claim, rows []pullRequestRow, outcomes []storedversion.Outcome) {
	var mergedAt []pullRequestMergedAtRegressionGuarded
	var reviews []pullRequestReviewsCarriedForward
	rest := make([]storedversion.Outcome, 0, len(outcomes))
	for i, outcome := range outcomes {
		other := storedversion.Outcome{Key: outcome.Key}
		reviewUnitRefused := false
		for _, column := range outcome.Refused {
			if column == "merged_at" && rows[i].MergedAt != nil {
				mergedAt = append(mergedAt, pullRequestMergedAtRegressionGuarded{
					RepoID: rows[i].RepoID, Number: rows[i].Number, StoredMergedAt: *rows[i].MergedAt,
				})
				continue
			}
			if column == "first_review_at" || column == "changes_requested_count" || column == "reviews_count" {
				reviewUnitRefused = true
				continue
			}
			other.Refused = append(other.Refused, column)
		}
		if reviewUnitRefused && rows[i].FirstReviewAt != nil {
			slog.Default().LogAttrs(ctx, slog.LevelWarn, pullRequestReviewRegressionRefusedEvent,
				slog.String("org_id", claim.OrgID), slog.String("provider", claim.Provider),
				slog.String("dataset", claim.Dataset), slog.String("unit_id", claim.ID),
				slog.String("repo_id", rows[i].RepoID), slog.Int("number", rows[i].Number),
				slog.Time("stored_first_review_at", rows[i].FirstReviewAt.UTC()),
				slog.Int("stored_reviews_count", rows[i].ReviewsCount),
				slog.Int("stored_changes_requested_count", rows[i].ChangesRequestedCount),
			)
		}
		carriedReviews := false
		for _, column := range outcome.Carried {
			if rows[i].ReviewsLookupFailed && (column == "first_review_at" || column == "changes_requested_count" || column == "reviews_count") {
				carriedReviews = true
				continue
			}
			other.Carried = append(other.Carried, column)
		}
		if carriedReviews && (rows[i].FirstReviewAt != nil || rows[i].ReviewsCount != 0 || rows[i].ChangesRequestedCount != 0) {
			reviews = append(reviews, pullRequestReviewsCarriedForward{RepoID: rows[i].RepoID, Number: rows[i].Number})
		}
		rest = append(rest, other)
	}
	logPullRequestMergedAtRegressionGuarded(ctx, claim, mergedAt)
	logPullRequestReviewRegressionGuarded(ctx, claim, reviews)
	pullRequestContract.Log(ctx, claim.OrgID, storedVersionCarriedEvent, storedVersionRefusedEvent, rest)
}

// StoredVersionSpecs lists the provider-sync writers under a stored-version
// contract, keyed by table, for the invariant enumeration.
func StoredVersionSpecs() map[string][]storedversion.Spec {
	return map[string][]storedversion.Spec{
		"git_pull_requests": {{
			Name: "provider sync pull requests", Contract: pullRequestContract, Insert: pullRequestInsert,
			Carry: func(payload map[string]any) map[string]bool {
				_, stated := payload[reviewsLookupField]
				return pullRequestCarry(pullRequestRow{ReviewsLookupFailed: !stated})
			},
		}},
		"git_pull_request_reviews": {{
			Name: "provider sync reviews", Contract: pullRequestReviewContract, Insert: pullRequestReviewInsert,
			Carry: func(map[string]any) map[string]bool { return map[string]bool{} },
		}},
		"deployments": {{
			Name: "provider sync deployments", Contract: deploymentsContract, Insert: deploymentsInsert,
			Carry: func(payload map[string]any) map[string]bool {
				_, lifecycle := payload[lifecycleLookupField]
				_, pullRequest := payload[pullRequestLookupField]
				return deploymentCarry(deploymentRow{LifecycleLookupFailed: !lifecycle, PullRequestLookupFailed: !pullRequest})
			},
		}},
		"repos": {{
			Name: "provider sync repositories", Contract: repositoryContract, Insert: repositoryInsert,
			Carry: func(payload map[string]any) map[string]bool {
				_, statesID := payload[repositoryProviderRepoIDField]
				_, statesPath := payload[repositoryIdentityPathField]
				carry := repositoryCarry(statesID, statesPath, false)
				for field := range repositoryTombstoneKept {
					if _, stated := payload[field]; !stated {
						carry[field] = true
					}
				}
				return carry
			},
		}},
		"git_commits": {{
			Name: "provider sync commits", Contract: gitCommitsContract, Insert: gitCommitsInsert,
			Carry: func(map[string]any) map[string]bool { return map[string]bool{} },
		}},
		"work_items": {
			{
				Name: "provider sync work items", Contract: workItemsContract, Insert: withHeldWorkItemColumns(gitHubWorkItemsInsert),
				NullIsUnstated: true, Carry: workItemsPayloadCarry(workItemsContract),
			},
			{
				Name: "provider sync dated work items", Contract: datedWorkItemsContract, Insert: withHeldWorkItemColumns(gitHubWorkItemsInsert),
				NullIsUnstated: true, Carry: workItemsPayloadCarry(datedWorkItemsContract),
			},
			{
				Name: "provider sync linear work items", Contract: datedWorkItemsContract, Insert: withHeldWorkItemColumns(linearWorkItemsInsert),
				NullIsUnstated: true, Carry: workItemsPayloadCarry(datedWorkItemsContract),
			},
		},
		"projects": projectsStoredVersionSpecs(),
	}
}

const workItemDescriptionField = "description"

// workItemsHeldColumns are the work_items columns the Python-parity column
// lists omit, so the writers append them. description carries the bounded
// provider text when the row states one and the held value otherwise;
// priority_raw and service_class never get a provider value and carry the
// held one. due_at is written as the provider row states it when the row's
// provider states due dates (workItemDueAtStated) and carries the held value
// otherwise.
var workItemsHeldColumns = []string{"description", "priority_raw", "service_class", "due_at"}

// workItemDueAtStated reports whether a provider's work-item rows state a due
// date: GitLab due_date, Jira duedate and Linear dueDate. A row of such a
// provider with no date states "none", so a due date removed at the provider
// is cleared. GitHub issues have no due date of their own (a milestone's
// due_on is the sprint's end), so a GitHub row states nothing and keeps the
// held value; so does any provider not named here.
func workItemDueAtStated(provider string) bool {
	switch provider {
	case "gitlab", "jira", "linear":
		return true
	}
	return false
}

func workItemsContractFor(row workItemStoredRow) storedversion.Contract {
	if workItemRowStatesDueAt(row) {
		return datedWorkItemsContract
	}
	return workItemsContract
}

func workItemsContractColumns(dueAt storedversion.Column) []storedversion.Column {
	return joinColumns(
		contractColumns(storedversion.Identity, "repo_id", "work_item_id"),
		contractColumns(storedversion.Writer, "provider"),
		contractColumns(storedversion.Stated, "title", "type", "status", "status_raw", "project_key", "project_id",
			"native_team_key", "project_name", "assignees", "reporter", "created_at", "updated_at"),
		contractColumns(storedversion.StateCoupled, "started_at", "completed_at", "closed_at"),
		contractColumns(storedversion.Stated, "labels", "story_points", "sprint_id", "sprint_name", "parent_id", "epic_id", "url"),
		contractColumns(storedversion.Writer, "last_synced", "org_id", "source_id"),
		[]storedversion.Column{
			{Name: "description", Rule: storedversion.Unstated, Fields: []string{workItemDescriptionField}},
			{Name: "priority_raw", Rule: storedversion.NoField},
			{Name: "service_class", Rule: storedversion.NoField}, dueAt,
		},
	)
}

// workItemsContract is the contract table of the provider-sync work-item
// writers for rows whose provider states no due date (github): every column
// of the Python-parity list is stated as the provider row produces it, and
// priority_raw, service_class and due_at are R1.
var workItemsContract = storedversion.Contract{Writer: "provider_sync", Table: "work_items", Columns: workItemsContractColumns(
	storedversion.Column{Name: "due_at", Rule: storedversion.NoField},
)}

// datedWorkItemsContract is the same writer's contract table for rows whose
// provider states a due date (gitlab, jira, linear): due_at is stated, a
// value replaces the held one and a stated none clears it.
var datedWorkItemsContract = storedversion.Contract{Writer: "provider_sync", Table: "work_items", Columns: workItemsContractColumns(
	storedversion.Column{Name: "due_at", Rule: storedversion.Stated, Fields: []string{"due_at"}},
)}

func workItemsCarry(contract storedversion.Contract, descriptionUnstated bool) map[string]bool {
	return contract.Carry(func(field string) bool { return field == workItemDescriptionField && descriptionUnstated })
}

func workItemsPayloadCarry(contract storedversion.Contract) func(map[string]any) map[string]bool {
	return func(payload map[string]any) map[string]bool {
		_, stated := payload[workItemDescriptionField].(string)
		return workItemsCarry(contract, !stated)
	}
}

// withHeldWorkItemColumns appends the held columns to a Python-parity
// work_items insert.
func withHeldWorkItemColumns(insert string) string {
	end := strings.LastIndexByte(insert, ')')
	return insert[:end] + ", " + strings.Join(workItemsHeldColumns, ", ") + insert[end:]
}

func workItemStoredVersionRows(rows []workItemStoredRow) []storedversion.Row {
	stored := make([]storedversion.Row, len(rows))
	for i, row := range rows {
		values := append(row.values(), make([]any, len(workItemsHeldColumns))...)
		values[len(values)-len(workItemsHeldColumns)] = row.Description
		if workItemRowStatesDueAt(row) {
			values[len(values)-1] = nullableTimePointer(row.DueAt)
		}
		stored[i] = storedversion.Row{
			Values: values,
			Carry:  workItemsCarry(workItemsContractFor(row), workItemDescriptionUnstated(row.Description)),
		}
	}
	return stored
}

// writeWorkItemsKeepingHeldColumns inserts the projected rows with the held
// columns carried from each key's current version. A failed read fails the
// write before any insert.
func writeWorkItemsKeepingHeldColumns(
	ctx context.Context, conn driver.Conn, orgID, insert string, rows []workItemStoredRow,
) error {
	extended := withHeldWorkItemColumns(insert)
	stored := workItemStoredVersionRows(rows)
	for _, dated := range []bool{false, true} {
		contract := workItemsContract
		if dated {
			contract = datedWorkItemsContract
		}
		var group []storedversion.Row
		var positions []int
		for i, row := range rows {
			if workItemRowStatesDueAt(row) == dated {
				group = append(group, stored[i])
				positions = append(positions, i)
			}
		}
		if len(group) == 0 {
			continue
		}
		outcomes, err := contract.Apply(ctx, conn, orgID, extended, group)
		if err != nil {
			return err
		}
		for j, i := range positions {
			stored[i] = group[j]
		}
		contract.Log(ctx, orgID, storedVersionCarriedEvent, storedVersionRefusedEvent, outcomes)
	}
	logWorkItemDueDates(ctx, rows)
	logWorkItemHierarchy(ctx, rows)
	batch, err := conn.PrepareBatch(ctx, extended)
	if err != nil {
		return err
	}
	defer batch.Abort()
	for _, row := range stored {
		if err := batch.Append(row.Values...); err != nil {
			return err
		}
	}
	if err := batch.Send(); err != nil {
		return err
	}
	recordWorkItemsDoneWithoutCompletedAt(ctx, rows)
	return nil
}

const (
	workItemDueDatesEvent    = "providersync.work_items.due_dates"
	workItemDueAtAbsentEvent = "providersync.work_items.due_at_absent_kept_held"
)

// workItemRowStatesDueAt reports whether a row states the provider's due date
// (or none). A row of a dated provider decoded from an effect with no due_at
// key states nothing: the held value is kept (see decodeWorkItemEffectRows).
func workItemRowStatesDueAt(row workItemStoredRow) bool {
	return workItemDueAtStated(row.Provider) && !row.DueAtAbsent
}

// decodeWorkItemEffectRows decodes work_items effect rows and marks each row
// whose JSON has no due_at key. A prepared snapshot written before the
// projection kept due_at has none; replaying it must not read as "the provider
// states no due date" and clear a held one. A row built by a normalizer always
// has the key (null when the provider states none).
func decodeWorkItemEffectRows[T any](effect EffectBatch, markAbsent func(*T)) ([]T, error) {
	rows, err := decodeEffectRows[T](effect)
	if err != nil {
		return nil, err
	}
	for i, raw := range effect.Rows {
		var probe struct {
			DueAt json.RawMessage `json:"due_at"`
		}
		if json.Unmarshal(raw, &probe) != nil {
			return nil, ErrEffectRecoveryUnsafe
		}
		if probe.DueAt == nil {
			markAbsent(&rows[i])
		}
	}
	return rows, nil
}

// logWorkItemDueDates counts, for one write, the rows whose provider states a
// due date and how many of them state one; counts only, no ids or text. Rows
// of a dated provider that carried no due_at key are a warning: their held
// value was kept instead of the provider's statement.
func logWorkItemDueDates(ctx context.Context, rows []workItemStoredRow) {
	dated, withDueDate, absent := 0, 0, 0
	for _, row := range rows {
		switch {
		case workItemRowStatesDueAt(row):
			dated++
			if row.DueAt != nil {
				withDueDate++
			}
		case workItemDueAtStated(row.Provider):
			absent++
		}
	}
	slog.DebugContext(ctx, workItemDueDatesEvent, "rows", len(rows), "dated_provider_rows", dated, "with_due_date", withDueDate)
	if absent > 0 {
		slog.WarnContext(ctx, workItemDueAtAbsentEvent, "rows", absent)
	}
}

const repositoryInsert = `
INSERT INTO repos (
  id, org_id, repo, ref, created_at, settings, tags, provider, last_synced, provider_repo_id, identity_path,
  is_deleted, deleted_at
)`

const (
	repositoryProviderRepoIDField = "provider_repo_id"
	repositoryIdentityPathField   = "identity_path"
)

// repositoryTombstoneKept are the columns a tombstone version does not state: the provider no longer
// shows the repository, so repo, created_at, settings and tags keep the held version's values.
var repositoryTombstoneKept = map[string]bool{"repo": true, "created_at": true, "settings": true, "tags": true}

// repositoryContract is the provider-sync repository writer's contract table
// (github and gitlab share it). The provider row never carries a default
// branch, so ref is R1 and keeps the value the key already holds.
// provider_repo_id is R2: a row that names the provider's stable id states
// it, a row without one (GitHub today) keeps the held id. identity_path, the
// path the id was minted from, is R2 the same way. Every other column
// is stated by the provider fetch. source_id is not written: a provider
// version names no external source.
var repositoryContract = storedversion.Contract{Writer: "provider_sync", Table: "repos", Columns: joinColumns(
	contractColumns(storedversion.Identity, "id"),
	contractColumns(storedversion.Writer, "org_id"),
	contractColumns(storedversion.Unstated, "repo"),
	[]storedversion.Column{{Name: "ref", Rule: storedversion.NoField}},
	contractColumns(storedversion.Unstated, "created_at", "settings", "tags"),
	contractColumns(storedversion.Writer, "provider", "last_synced"),
	contractColumns(storedversion.Unstated, repositoryProviderRepoIDField, repositoryIdentityPathField),
	contractColumns(storedversion.Stated, "is_deleted", "deleted_at"),
)}

func repositoryCarry(statesProviderRepoID, statesIdentityPath, tombstone bool) map[string]bool {
	return repositoryContract.Carry(func(field string) bool {
		return (field == repositoryProviderRepoIDField && !statesProviderRepoID) ||
			(field == repositoryIdentityPathField && !statesIdentityPath) ||
			(tombstone && repositoryTombstoneKept[field])
	})
}

// applyRepositoryContract reads the held version of every row's key and
// writes the kept ref, provider_repo_id and identity_path back into the rows; WriteEffect
// and the recovery readback's expected rows both go through it.
func applyRepositoryContract(ctx context.Context, conn storedversion.Querier, claim Claim, rows []repositoryRow, log bool) error {
	stored := make([]storedversion.Row, len(rows))
	for i, row := range rows {
		stored[i] = storedversion.Row{
			Values: []any{row.ID, row.OrgID, row.Repo, nullableStringPointer(row.Ref), row.CreatedAt, row.Settings, row.Tags, row.Provider, row.LastSynced, row.ProviderRepoID, row.IdentityPath, row.IsDeleted, nullableTimePointer(row.DeletedAt)},
			Carry:  repositoryCarry(row.ProviderRepoID != "", row.IdentityPath != "", row.IsDeleted == 1),
		}
	}
	outcomes, err := repositoryContract.Apply(ctx, conn, claim.OrgID, repositoryInsert, stored)
	if err != nil {
		return err
	}
	positions, err := storedversion.Positions(repositoryInsert)
	if err != nil {
		return err
	}
	for i := range rows {
		switch held := stored[i].Values[positions["ref"]].(type) {
		case nil:
			rows[i].Ref = nil
		case string:
			rows[i].Ref = &held
		default:
			return fmt.Errorf("stored version: repos ref %T is not a string", held)
		}
		switch held := stored[i].Values[positions[repositoryProviderRepoIDField]].(type) {
		case nil:
			rows[i].ProviderRepoID = ""
		case string:
			rows[i].ProviderRepoID = held
		default:
			return fmt.Errorf("stored version: repos provider_repo_id %T is not a string", held)
		}
		switch held := stored[i].Values[positions[repositoryIdentityPathField]].(type) {
		case nil:
			rows[i].IdentityPath = ""
		case string:
			rows[i].IdentityPath = held
		default:
			return fmt.Errorf("stored version: repos identity_path %T is not a string", held)
		}
		if rows[i].IsDeleted == 1 {
			if err := adoptHeldTombstoneColumns(&rows[i], stored[i].Values, positions); err != nil {
				return err
			}
		}
	}
	if log {
		repositoryContract.Log(ctx, claim.OrgID, storedVersionCarriedEvent, storedVersionRefusedEvent, outcomes)
	}
	return nil
}

// heldNullableString reads a Nullable(String) kept column: NULL is the empty string.
func heldNullableString(value any, column string) (string, error) {
	switch held := value.(type) {
	case nil:
		return "", nil
	case string:
		return held, nil
	default:
		return "", fmt.Errorf("stored version: repos %s %T is not a string", column, value)
	}
}

// adoptHeldTombstoneColumns copies the held repo, created_at, settings and tags a tombstone version keeps
// into the row, so a readback compares the row that was written.
func adoptHeldTombstoneColumns(row *repositoryRow, values []any, positions map[string]int) error {
	repo, ok := values[positions["repo"]].(string)
	if !ok {
		return fmt.Errorf("stored version: repos repo %T is not a string", values[positions["repo"]])
	}
	createdAt, ok := values[positions["created_at"]].(time.Time)
	if !ok {
		return fmt.Errorf("stored version: repos created_at %T is not a time", values[positions["created_at"]])
	}
	settings, err := heldNullableString(values[positions["settings"]], "settings")
	if err != nil {
		return err
	}
	tags, err := heldNullableString(values[positions["tags"]], "tags")
	if err != nil {
		return err
	}
	row.Repo, row.CreatedAt, row.Settings, row.Tags = repo, createdAt, settings, tags
	return nil
}

const gitCommitsInsert = `INSERT INTO git_commits (org_id, repo_id, hash, message, author_name, author_email, author_when, committer_name, committer_email, committer_when, parents, last_synced)`

// gitCommitsContract: a commit is immutable and the provider fetch states
// every column; source_id is not written, as for repositories.
var gitCommitsContract = storedversion.Contract{Writer: "provider_sync", Table: "git_commits", Columns: joinColumns(
	contractColumns(storedversion.Writer, "org_id"),
	contractColumns(storedversion.Identity, "repo_id", "hash"),
	contractColumns(storedversion.Stated, "message", "author_name", "author_email", "author_when",
		"committer_name", "committer_email", "committer_when", "parents"),
	contractColumns(storedversion.Writer, "last_synced"),
)}

// Source fields of the lookup-derived deployment columns: unstated for a row
// whose statuses or per-SHA pull request lookup failed this pass.
const (
	lifecycleLookupField   = "lifecycle_lookup"
	pullRequestLookupField = "pull_request_lookup"
)

const deploymentsInsert = `INSERT INTO deployments (repo_id, deployment_id, status, environment, started_at, finished_at, deployed_at, merged_at, pull_request_number, pull_request_tier, commit_sha, release_ref, release_ref_confidence, org_id, last_synced)`

// deploymentsContract is the provider-sync deployment writer's contract table
// (github and gitlab share it). The lifecycle columns are unstated when the
// statuses lookup failed and the merged pull request pair when the per-SHA
// lookup failed; every other column is stated. merged_at is terminal and
// pull_request_number is kept together with it: a lookup that succeeds with
// no pull request over a held merge keeps both, since a deployed commit's
// merged pull request cannot un-merge.
var deploymentsContract = storedversion.Contract{Writer: "provider_sync", Table: "deployments", Columns: joinColumns(
	contractColumns(storedversion.Identity, "repo_id", "deployment_id"),
	[]storedversion.Column{{Name: "status", Rule: storedversion.Unstated, Fields: []string{lifecycleLookupField}}},
	contractColumns(storedversion.Stated, "environment"),
	[]storedversion.Column{
		{Name: "started_at", Rule: storedversion.Unstated, Fields: []string{lifecycleLookupField}},
		{Name: "finished_at", Rule: storedversion.Unstated, Fields: []string{lifecycleLookupField}},
	},
	contractColumns(storedversion.Stated, "deployed_at"),
	[]storedversion.Column{
		{Name: "merged_at", Rule: storedversion.Unstated, Fields: []string{pullRequestLookupField}, Terminal: true},
		{Name: "pull_request_number", Rule: storedversion.Unstated, Fields: []string{pullRequestLookupField}, With: "merged_at"},
		{Name: "pull_request_tier", Rule: storedversion.Unstated, Fields: []string{pullRequestLookupField}, With: "merged_at"},
	},
	contractColumns(storedversion.Stated, "commit_sha", "release_ref", "release_ref_confidence"),
	contractColumns(storedversion.Writer, "org_id", "last_synced"),
)}

func deploymentCarry(row deploymentRow) map[string]bool {
	return deploymentsContract.Carry(func(field string) bool {
		return (field == lifecycleLookupField && row.LifecycleLookupFailed) ||
			(field == pullRequestLookupField && row.PullRequestLookupFailed)
	})
}

func deploymentValues(row deploymentRow) []any {
	var number any
	if row.PullRequestNumber != nil {
		number = uint32(*row.PullRequestNumber)
	}
	return []any{
		row.RepoID, row.DeploymentID, nullableStringPointer(row.Status), nullableStringPointer(row.Environment),
		nullableTimePointer(row.StartedAt), nullableTimePointer(row.FinishedAt), nullableTimePointer(row.DeployedAt),
		nullableTimePointer(row.MergedAt), number, row.PullRequestTier, row.CommitSHA, row.ReleaseRef, row.ReleaseRefConfidence, row.OrgID, row.LastSynced,
	}
}

// setDeploymentKept writes a kept column's value back into the typed row.
func setDeploymentKept(row *deploymentRow, column string, value any) error {
	var err error
	switch column {
	case "status":
		switch held := value.(type) {
		case nil:
			row.Status = nil
		case string:
			row.Status = &held
		default:
			err = fmt.Errorf("stored version: deployments status %T is not a string", value)
		}
	case "started_at":
		row.StartedAt, err = heldTime(value)
	case "finished_at":
		row.FinishedAt, err = heldTime(value)
	case "merged_at":
		row.MergedAt, err = heldTime(value)
	case "pull_request_number":
		switch held := value.(type) {
		case nil:
			row.PullRequestNumber = nil
		case uint32:
			number := int(held)
			row.PullRequestNumber = &number
		default:
			err = fmt.Errorf("stored version: deployments pull_request_number %T is not a count", value)
		}
	case "pull_request_tier":
		switch held := value.(type) {
		case nil:
			row.PullRequestTier = ""
		case string:
			row.PullRequestTier = held
		default:
			err = fmt.Errorf("stored version: deployments pull_request_tier %T is not a string", value)
		}
	default:
		err = fmt.Errorf("stored version: deployments column %s is not kept", column)
	}
	return err
}

// deploymentPullRequestRegressionRefusedEvent names a successful per-SHA
// lookup that found no pull request over a held merge; the held merged_at and
// pull_request_number are kept as one unit.
const deploymentPullRequestRegressionRefusedEvent = "providersync.deployment.pull_request_regression_refused"

// applyDeploymentContract reads the held version of every row's key and
// rewrites the rows in place as the contract says. WriteEffect and the
// recovery readback's expected rows both go through it; a failed read fails
// the caller.
func applyDeploymentContract(ctx context.Context, conn storedversion.Querier, claim Claim, rows []deploymentRow, log bool) error {
	stored := make([]storedversion.Row, len(rows))
	for i, row := range rows {
		stored[i] = storedversion.Row{Values: deploymentValues(row), Carry: deploymentCarry(row)}
	}
	outcomes, err := deploymentsContract.Apply(ctx, conn, claim.OrgID, deploymentsInsert, stored)
	if err != nil {
		return err
	}
	positions, err := storedversion.Positions(deploymentsInsert)
	if err != nil {
		return err
	}
	for i := range rows {
		for _, column := range deploymentsContract.Kept() {
			if err := setDeploymentKept(&rows[i], column, stored[i].Values[positions[column]]); err != nil {
				return err
			}
		}
	}
	if log {
		logDeploymentOutcomes(ctx, claim, rows, outcomes)
	}
	return nil
}

// logDeploymentOutcomes keeps the named guard events: the lifecycle and the
// pull request pair carried over a failed lookup, and the pair refused over
// an empty lookup. Other kept columns log under the stored-version events.
func logDeploymentOutcomes(ctx context.Context, claim Claim, rows []deploymentRow, outcomes []storedversion.Outcome) {
	var lifecycle []deploymentLifecycleCarriedForward
	var pullRequests []deploymentPullRequestCarriedForward
	rest := make([]storedversion.Outcome, 0, len(outcomes))
	for i, outcome := range outcomes {
		other := storedversion.Outcome{Key: outcome.Key}
		lifecycleCarried, pullRequestCarried := false, false
		for _, column := range outcome.Carried {
			switch {
			case rows[i].LifecycleLookupFailed && (column == "status" || column == "started_at" || column == "finished_at"):
				lifecycleCarried = true
			case rows[i].PullRequestLookupFailed && (column == "merged_at" || column == "pull_request_number" || column == "pull_request_tier"):
				pullRequestCarried = true
			default:
				other.Carried = append(other.Carried, column)
			}
		}
		if lifecycleCarried {
			lifecycle = append(lifecycle, deploymentLifecycleCarriedForward{RepoID: rows[i].RepoID, DeploymentID: rows[i].DeploymentID})
		}
		if pullRequestCarried {
			pullRequests = append(pullRequests, deploymentPullRequestCarriedForward{RepoID: rows[i].RepoID, DeploymentID: rows[i].DeploymentID})
		}
		pairRefused := false
		for _, column := range outcome.Refused {
			if column == "merged_at" || column == "pull_request_number" || column == "pull_request_tier" {
				pairRefused = true
				continue
			}
			other.Refused = append(other.Refused, column)
		}
		if pairRefused && rows[i].MergedAt != nil {
			attrs := []slog.Attr{
				slog.String("org_id", claim.OrgID), slog.String("provider", claim.Provider),
				slog.String("dataset", claim.Dataset), slog.String("unit_id", claim.ID),
				slog.String("repo_id", rows[i].RepoID), logging.ProviderIDAttr("deployment_id", rows[i].DeploymentID),
				slog.Time("stored_merged_at", rows[i].MergedAt.UTC()),
			}
			if rows[i].PullRequestNumber != nil {
				attrs = append(attrs, slog.Int("stored_pull_request_number", *rows[i].PullRequestNumber))
			}
			slog.Default().LogAttrs(ctx, slog.LevelWarn, deploymentPullRequestRegressionRefusedEvent, attrs...)
		}
		rest = append(rest, other)
	}
	logDeploymentLifecycleRegressionGuarded(ctx, claim, lifecycle)
	logDeploymentPullRequestRegressionGuarded(ctx, claim, pullRequests)
	deploymentsContract.Log(ctx, claim.OrgID, storedVersionCarriedEvent, storedVersionRefusedEvent, rest)
}
