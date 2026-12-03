// Package admin's org-deletion route (CHAOS-6306): org_deletion.py's
// OrganizationDeletionService, a dynamic scan+purge of every org-scoped
// Postgres table (orgDeletionTargets, in internal/apiservice/admin/
// orgdeletion_targets.go) and every org_id-bearing ClickHouse table
// (discovered live from system.columns, not by regexing migration files
// the way org_deletion.py does -- a named, accepted divergence proven
// equivalent by a live oracle), plus a best-effort PagerDuty OAuth
// revocation before the encrypted local credential copy is deleted.
package admin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// jobStatusDisabled is JobStatus.DISABLED.value (settings.py's int enum).
const jobStatusDisabled = 2

// whereClause returns this target's scoping SQL (a $1-parameterized WHERE
// condition, no leading "WHERE") and whether $1 must bind the org's
// uuid.UUID (a native uuid column) or its string form (text/varchar).
func (t deletionTarget) whereClause() (clause string, bindUUID bool) {
	if t.Direct != nil {
		return fmt.Sprintf("%s = $1", t.Direct.Column), t.Direct.UUIDType
	}
	v := t.Via
	return fmt.Sprintf("%s IN (SELECT %s FROM %s WHERE %s = $1)", v.Column, v.SubIDColumn, v.SubTable, v.SubOrgColumn), v.UUIDOrgColumn
}

func (t deletionTarget) bindValue(orgUUID uuid.UUID, orgIDStr string) any {
	_, bindUUID := t.whereClause()
	if bindUUID {
		return orgUUID
	}
	return orgIDStr
}

func (t deletionTarget) countSQL() string {
	clause, _ := t.whereClause()
	return fmt.Sprintf("SELECT count(*) FROM %s WHERE %s", t.Table, clause)
}

func (t deletionTarget) deleteSQL() string {
	clause, _ := t.whereClause()
	return fmt.Sprintf("DELETE FROM %s WHERE %s", t.Table, clause)
}

// deleteOrganization is orgs.py's delete_organization: DELETE
// /orgs/{org_id}?dry_run=bool, Superuser. A nonexistent org_id is not a
// 404 -- every count comes back 0 and the response is the same shape as a
// real deletion, matching org_deletion.py exactly (it never checks
// existence before scanning).
func (h *handlers) deleteOrganization(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	// org_deletion.py's _uuid_org_id: a malformed org_id is caught by the
	// ROUTER as ValueError -> HTTPException(400, "Invalid organization
	// id"); every other org route answers this same 400 (pathOrgID).
	orgUUID, parseErr := uuid.Parse(r.PathValue("org_id"))
	if parseErr != nil {
		policy.WriteDetail(w, http.StatusBadRequest, "Invalid organization id", nil)
		return
	}

	dryRun, boolErr := queryBool(httpapi.Query(r), "dry_run", false)
	if boolErr != nil {
		writeQueryError(w, boolErr)
		return
	}

	result, err := h.deleteOrganizationData(ctx, orgUUID, dryRun)
	if err != nil {
		var refused *orgDeletionRefusedError
		if errors.As(err, &refused) {
			policy.WriteDetail(w, http.StatusServiceUnavailable, orgDeletionRefusedDetail, nil)
			return
		}
		var incomplete *orgDeletionIncompleteError
		if errors.As(err, &incomplete) {
			policy.WriteDetail(w, http.StatusInternalServerError, orgDeletionIncompleteDetail, nil)
			return
		}
		var denied *orgDeletionAuthError
		if errors.As(err, &denied) {
			writeOrgDeletionAuthError(w)
			return
		}
		if errors.Is(err, errOrgDeletionRevocationInFlight) {
			policy.WriteDetail(w, http.StatusServiceUnavailable, orgDeletionRevocationInFlightDetail, nil)
			return
		}
		if errors.Is(err, errOrgDeletionMembershipsRemain) {
			policy.WriteDetail(w, http.StatusConflict, orgDeletionMembershipsRemainDetail, nil)
			return
		}
		if errors.Is(err, errOrgDeletionACRRevoke) {
			policy.WriteDetail(w, http.StatusServiceUnavailable, orgDeletionACRRevokeAnswer(err), nil)
			return
		}
		var step *orgDeletionStepError
		if errors.As(err, &step) {
			h.logger.ErrorContext(ctx, "admin: org deletion "+step.step+" failed", "error", step.err)
		}
		policy.WriteInternal(w)
		return
	}

	policy.WriteModel(w, http.StatusOK, result.json(), nil)
}

// orgDeletionRevocationInFlightDetail is the answer to a delete that found a
// pending PagerDuty revocation of the organization held by another sender
// (the revocation worker mid-send): nothing was purged; the delete is repeated.
const orgDeletionRevocationInFlightDetail = "A PagerDuty revocation of this organization is being sent; run the delete again. Nothing was deleted."

// orgDeletionStepError names which step of an organization deletion failed;
// the route logs the step, the operator verb prints the cause.
type orgDeletionStepError struct {
	step string
	err  error
}

func (e *orgDeletionStepError) Error() string { return e.err.Error() }
func (e *orgDeletionStepError) Unwrap() error { return e.err }

// deleteOrganizationData is org_deletion.py's OrganizationDeletionService.delete
// after the org id is parsed: the one sequence the route and the operator verb
// (Operator.DeleteOrg) both run. It fails closed on ClickHouse (see
// orgdeletion_clickhouse.go): the preflight runs before every count, revoke
// and delete; a purge failure after the Postgres commit is an
// *orgDeletionIncompleteError.
func (h *handlers) deleteOrganizationData(ctx context.Context, orgUUID uuid.UUID, dryRun bool) (*orgDeletionResult, error) {
	orgIDStr := orgUUID.String()
	preflight := h.openOrgDeletionClickHouse
	if preflight == nil {
		preflight = h.orgDeletionClickHousePreflight
	}
	ch, err := preflight(ctx)
	if err != nil {
		var refused *orgDeletionRefusedError
		if errors.As(err, &refused) {
			h.logOrgDeletionRefused(ctx, orgIDStr, dryRun, refused)
		}
		return nil, err
	}
	defer func() { _ = ch.conn.Close() }()
	if !dryRun {
		if err := h.deprovisionBeforeDelete(ctx, orgUUID); err != nil {
			return nil, err
		}
		if err := h.revokeACRBeforeDelete(ctx, orgUUID); err != nil {
			return nil, err
		}
	}

	result := &orgDeletionResult{
		organizationID:     orgIDStr,
		dryRun:             dryRun,
		timestamp:          pyTimeString(h.now()),
		postgresTableCount: map[string]int64{},
		clickhouseCount:    map[string]int64{},
	}

	if err := h.orgDeletionCredentialCounts(ctx, orgUUID, orgIDStr, result); err != nil {
		return nil, &orgDeletionStepError{"credential counts", err}
	}

	// PagerDuty is revoked BEFORE the per-target count below (never
	// after), on a real delete only -- matching org_deletion.py's own
	// sequence exactly: a revoked pending revocation row is gone by the
	// time provider_oauth_revocations is counted, so the response's count
	// there is 0, not 1, on both planes.
	if !dryRun {
		if err := h.orgDeletionRevokePagerDuty(ctx, orgIDStr); err != nil {
			return nil, &orgDeletionStepError{"pagerduty revoke", err}
		}
	}

	if err := h.orgDeletionCountTargets(ctx, orgUUID, orgIDStr, result); err != nil {
		return nil, &orgDeletionStepError{"target counts", err}
	}

	if !dryRun {
		if err := h.orgDeletionPurgePostgres(ctx, orgUUID, orgIDStr, result); err != nil {
			if errors.Is(err, errOrgDeletionMembershipsRemain) {
				h.logMembershipsRemain(ctx, orgIDStr, err)
			}
			return nil, &orgDeletionStepError{"postgres purge", err}
		}
	}

	if err := h.orgDeletionPurgeClickHouse(ctx, ch, orgIDStr, dryRun, result); err != nil {
		var incomplete *orgDeletionIncompleteError
		if !errors.As(err, &incomplete) {
			return nil, err
		}
		if dryRun {
			refused := &orgDeletionRefusedError{reason: refusalCountFailed, err: err}
			h.logOrgDeletionRefused(ctx, orgIDStr, dryRun, refused)
			return nil, refused
		}
		h.logger.ErrorContext(ctx, "admin: org deletion clickhouse purge incomplete",
			"org_id", orgIDStr, "tables", incomplete.tables, "postgres_committed", true, "error", h.redactClickHouse(incomplete.err))
		h.recordClickHousePurge(ctx, result.run, orgUUID, result, len(incomplete.tables))
		return nil, err
	}
	if !dryRun {
		h.recordClickHousePurge(ctx, result.run, orgUUID, result, 0)
	}
	h.logger.InfoContext(ctx, "admin: org deletion done",
		"org_id", orgIDStr, "dry_run", dryRun, "postgres_total", result.postgresTotal,
		"clickhouse_total", result.clickhouseTotal, "clickhouse_tables", len(result.clickhouseTables))
	return result, nil
}

// orgDeletionResult mirrors DeletionResult/DeletionResultResponse, field
// order matching the pydantic response model (pyjson.Object preserves
// insertion order).
type orgDeletionResult struct {
	organizationID     string
	dryRun             bool
	timestamp          string
	postgresTotal      int64
	postgresTables     []string
	postgresTableCount map[string]int64
	clickhouseTotal    int64
	clickhouseTables   []string
	clickhouseCount    map[string]int64
	disabledJobs       int64
	credentialsDeleted int64
	warnings           []string
	// run is the record context of a real delete, set by the Postgres purge; it is not part of the answer.
	run orgDeletionRun
}

func (r *orgDeletionResult) json() *pyjson.Object {
	postgres := pyjson.NewObject()
	postgres.Set("total", r.postgresTotal)
	postgresTables := pyjson.NewObject()
	for _, table := range r.postgresTables {
		postgresTables.Set(table, r.postgresTableCount[table])
	}
	postgres.Set("tables", postgresTables)

	clickhouseObj := pyjson.NewObject()
	clickhouseObj.Set("total", r.clickhouseTotal)
	clickhouseTables := pyjson.NewObject()
	for _, table := range r.clickhouseTables {
		clickhouseTables.Set(table, r.clickhouseCount[table])
	}
	clickhouseObj.Set("tables", clickhouseTables)

	warnings := make([]pyjson.Value, len(r.warnings))
	for i, w := range r.warnings {
		warnings[i] = w
	}

	out := pyjson.NewObject()
	out.Set("organization_id", r.organizationID)
	out.Set("dry_run", r.dryRun)
	out.Set("timestamp", r.timestamp)
	out.Set("postgres", postgres)
	out.Set("clickhouse", clickhouseObj)
	out.Set("disabled_jobs", r.disabledJobs)
	out.Set("credentials_deleted", r.credentialsDeleted)
	out.Set("warnings", warnings)
	return out
}

// orgDeletionCredentialCounts is delete()'s own first two counts
// (disabled_jobs, credentials_deleted) -- org_deletion.py runs these
// BEFORE _revoke_pagerduty_oauth_before_delete, and the per-target loop
// (orgDeletionCountTargets) AFTER it, so a real delete's response counts
// reflect PagerDuty's pending-revocation row already being gone. See the
// handler's own call sequence for why this is split from that loop rather
// than counted together.
func (h *handlers) orgDeletionCredentialCounts(ctx context.Context, orgUUID uuid.UUID, orgIDStr string, result *orgDeletionResult) error {
	var disabledJobs int64
	if err := h.store.Pool.QueryRow(ctx, "SELECT count(*) FROM scheduled_jobs WHERE org_id = $1", orgIDStr).Scan(&disabledJobs); err != nil {
		return fmt.Errorf("count scheduled_jobs: %w", err)
	}
	result.disabledJobs = disabledJobs

	var credentialRows, encryptedSettings, ssoSecretRows int64
	if err := h.store.Pool.QueryRow(ctx, "SELECT count(*) FROM integration_credentials WHERE org_id = $1", orgIDStr).Scan(&credentialRows); err != nil {
		return fmt.Errorf("count integration_credentials: %w", err)
	}
	if err := h.store.Pool.QueryRow(ctx, "SELECT count(*) FROM settings WHERE org_id = $1 AND is_encrypted = true", orgIDStr).Scan(&encryptedSettings); err != nil {
		return fmt.Errorf("count encrypted settings: %w", err)
	}
	if err := h.store.Pool.QueryRow(ctx, "SELECT count(*) FROM sso_providers WHERE org_id = $1 AND encrypted_secrets IS NOT NULL", orgUUID).Scan(&ssoSecretRows); err != nil {
		return fmt.Errorf("count sso_providers: %w", err)
	}
	result.credentialsDeleted = credentialRows + encryptedSettings + ssoSecretRows
	return nil
}

// orgDeletionCountTargets is delete()'s per-target counting loop, run
// AFTER orgDeletionRevokePagerDuty on a real delete (see the handler's own
// call sequence) so provider_oauth_revocations' count already reflects the
// pending row PagerDuty's own revoke just deleted -- matching Python's
// count = 0 there rather than counting it before revocation removes it.
func (h *handlers) orgDeletionCountTargets(ctx context.Context, orgUUID uuid.UUID, orgIDStr string, result *orgDeletionResult) error {
	for _, target := range orgDeletionTargets {
		var count int64
		if err := h.store.Pool.QueryRow(ctx, target.countSQL(), target.bindValue(orgUUID, orgIDStr)).Scan(&count); err != nil {
			return fmt.Errorf("count %s: %w", target.Table, err)
		}
		result.postgresTables = append(result.postgresTables, target.Table)
		result.postgresTableCount[target.Table] = count
		result.postgresTotal += count
	}
	return nil
}

// orgDeletionRevokePagerDuty is _revoke_pagerduty_oauth_before_delete:
// revoke every stored PagerDuty OAuth grant -- an active credential (whose
// decrypted payload is OAuthTokens' own JSON shape; the refresh token is
// revoked when present, else the access token, matching
// `tokens.refresh_token or tokens.access_token`), or a pending revocation
// record (whose decrypted payload IS the raw token, no JSON wrapping) --
// before its encrypted local copy is deleted below. A revoked pending
// revocation row is deleted here, same as Python's
// `await self.session.delete(pending)`; a credential row is left for the
// main purge pass, which deletes provider_oauth_credentials wholesale.
func (h *handlers) orgDeletionRevokePagerDuty(ctx context.Context, orgIDStr string) error {
	type credentialRow struct {
		credentialName string
		encrypted      string
	}
	credentialRowsQuery, err := h.store.Pool.Query(ctx,
		`SELECT credential_name, token_encrypted FROM provider_oauth_credentials WHERE org_id = $1 AND provider = 'pagerduty'`, orgIDStr)
	if err != nil {
		return fmt.Errorf("query pagerduty credentials: %w", err)
	}
	var credentials []credentialRow
	for credentialRowsQuery.Next() {
		var row credentialRow
		if err := credentialRowsQuery.Scan(&row.credentialName, &row.encrypted); err != nil {
			credentialRowsQuery.Close()
			return fmt.Errorf("scan pagerduty credential: %w", err)
		}
		credentials = append(credentials, row)
	}
	credentialRowsQuery.Close()

	owed, err := h.orgDeletionRevocationsOwed(ctx, orgIDStr)
	if err != nil {
		return err
	}
	if len(credentials) == 0 && !owed {
		return nil
	}
	if h.pagerDuty.ClientID == "" {
		return fmt.Errorf("PagerDuty OAuth configuration is unavailable for deletion")
	}

	for _, row := range credentials {
		plaintext, decryptErr := h.decryptor.Decrypt(secrets.NewValue(row.encrypted))
		if decryptErr != nil {
			return fmt.Errorf("decrypt pagerduty credential %s: %w", row.credentialName, decryptErr)
		}
		token, decodeErr := providerfoundation.PagerDutyStoredRevokeToken(plaintext)
		if decodeErr != nil {
			return fmt.Errorf("decode pagerduty credential %s: %w", row.credentialName, decodeErr)
		}
		if revokeErr := providerfoundation.RevokePagerDutyOAuthToken(ctx, h.httpDoer, h.pagerDuty, token); revokeErr != nil {
			return fmt.Errorf("revoke pagerduty credential %s: %w", row.credentialName, revokeErr)
		}
	}
	// The pending revocations, one row per transaction, claimed like every
	// other sender (pagerDutyRevocationClaimSQL, FOR UPDATE SKIP LOCKED): a row
	// another sender holds is mid-send, so it is skipped, never sent twice.
	for {
		sent, err := h.orgDeletionSendOneRevocation(ctx, orgIDStr)
		if err != nil {
			return err
		}
		if !sent {
			break
		}
	}
	// A row still owed now is one another sender holds (or one queued
	// meanwhile): purging would drop it while its send may still be refused.
	if owed, err := h.orgDeletionRevocationsOwed(ctx, orgIDStr); err != nil {
		return err
	} else if owed {
		return errOrgDeletionRevocationInFlight
	}
	return nil
}

// errOrgDeletionRevocationInFlight: a pending PagerDuty revocation of the
// organization is held by another sender; the delete stops before any purge.
var errOrgDeletionRevocationInFlight = errors.New("a pending PagerDuty revocation of the organization is being sent by another sender")

// orgDeletionRevocationOrgPredicate selects the organization's pending
// PagerDuty revocations ($1 is the organization).
const orgDeletionRevocationOrgPredicate = `org_id = $1 AND provider = 'pagerduty' AND status = 'pending'`

func (h *handlers) orgDeletionRevocationsOwed(ctx context.Context, orgIDStr string) (bool, error) {
	var owed bool
	if err := h.store.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM provider_oauth_revocations WHERE `+orgDeletionRevocationOrgPredicate+`)`, orgIDStr).Scan(&owed); err != nil {
		return false, fmt.Errorf("query pagerduty revocations: %w", err)
	}
	return owed, nil
}

// orgDeletionSendOneRevocation claims one pending revocation of the
// organization, sends it and deletes it, in one transaction; false when no
// row is free to claim. A decrypt or revoke failure rolls the row back and
// stops the delete, as before (fail fast; no attempt is recorded).
func (h *handlers) orgDeletionSendOneRevocation(ctx context.Context, orgIDStr string) (bool, error) {
	tx, err := h.store.Pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin pagerduty revocation: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	var id uuid.UUID
	var encrypted, keyVersion string
	if err := tx.QueryRow(ctx, pagerDutyRevocationClaimOneSQL(orgDeletionRevocationOrgPredicate), orgIDStr).Scan(&id, &encrypted, &keyVersion); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("claim pagerduty revocation: %w", err)
	}
	token, decodeErr := pagerDutyRevocationTokenOf(h.decryptor, encrypted, keyVersion)
	if decodeErr != nil {
		return false, fmt.Errorf("open pagerduty revocation %s: %w", id, decodeErr)
	}
	if revokeErr := providerfoundation.RevokePagerDutyOAuthToken(ctx, h.httpDoer, h.pagerDuty, token); revokeErr != nil {
		return false, fmt.Errorf("revoke pagerduty pending revocation %s: %w", id, revokeErr)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM provider_oauth_revocations WHERE id = $1`, id); err != nil {
		return false, fmt.Errorf("delete pagerduty revocation %s: %w", id, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit pagerduty revocation %s: %w", id, err)
	}
	return true, nil
}

// orgDeletionLockSQL are the purge's row locks, taken before any delete, in the auth lock order (the switches off: today's path).
var orgDeletionLockSQL = []string{
	`SELECT 1 FROM organizations WHERE id = $1 FOR NO KEY UPDATE`,
	`SELECT 1 FROM org_invites WHERE org_id = $1 ORDER BY id FOR UPDATE`,
	`SELECT 1 FROM memberships WHERE org_id = $1 ORDER BY id FOR UPDATE`,
}

// orgDeletionReducedLockSQL is the purge's one lock under the reduced api grant (CHAOS-10867). Every row-lock strength needs
// UPDATE on a column of the locked table, and the role holds none on org_invites and memberships, so those tables are not
// locked: the organization row (the role keeps a column UPDATE on it) serializes the purge against every other writer that
// takes it, the invite rows go by DELETE, and the membership rows are only counted. It stays NO KEY UPDATE, not UPDATE: an
// invite accept that holds its invite takes the foreign key's KEY SHARE on this row, and FOR UPDATE would cycle with it.
var orgDeletionReducedLockSQL = []string{
	`SELECT 1 FROM organizations WHERE id = $1 FOR NO KEY UPDATE`,
}

// orgDeletionMembershipCountSQL counts the organization's membership rows under the reduced grant: auth-service removes them in
// the deprovision before the purge, and go-api holds no DELETE on memberships then.
const orgDeletionMembershipCountSQL = `SELECT count(*) FROM memberships WHERE org_id = $1`

// errOrgDeletionMembershipsRemain: with the reduced api grant a membership row of the organization is left, and go-api may not
// delete it. The purge refuses before any write.
var errOrgDeletionMembershipsRemain = errors.New("membership rows of the organization remain")

// orgDeletionMembershipsRemainDetail is the answer to a delete that found a membership row left under the reduced grant.
const orgDeletionMembershipsRemainDetail = "Membership rows of this organization remain in go-api's tables. Nothing in Postgres was changed; retry the delete after auth-service removes the memberships."

// logMembershipsRemain is the one line of a delete refused because membership rows are left (reduced api grant).
func (h *handlers) logMembershipsRemain(ctx context.Context, orgID string, err error) {
	h.logger.WarnContext(ctx, "admin: org deletion refused: membership rows remain; retry the delete after auth-service removes the memberships",
		"org_id", orgID, "error", err)
}

// orgDeletionPurgePostgres disables every scheduled job for the org, then
// deletes every target with a nonzero count, all in one transaction --
// org_deletion.py's session.flush() at the end of its one implicit
// transaction is the same shape.
func (h *handlers) orgDeletionPurgePostgres(ctx context.Context, orgUUID uuid.UUID, orgIDStr string, result *orgDeletionResult) error {
	tx, err := h.store.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// The auth lock order (internal/auth/membership readPairs): the
	// public.organizations row, in the same position as step 3, then the
	// invite rows, then the membership rows, each ORDER BY id, before any
	// delete (a DELETE takes its rows in scan order). The organization comes
	// first, as in the admin PATCH and the Stripe subscription event, and
	// holds NO KEY UPDATE: an invite accept that holds its invite takes the
	// foreign key's KEY SHARE on this row, and FOR UPDATE here would cycle
	// with it. The final DELETE takes FOR UPDATE, as it always did.
	locks := orgDeletionLockSQL
	if h.authTablesReduced {
		locks = orgDeletionReducedLockSQL
	}
	for _, lock := range locks {
		if _, err := tx.Exec(ctx, lock, orgUUID); err != nil {
			return fmt.Errorf("lock: %w", err)
		}
	}
	if h.authTablesReduced {
		var remaining int64
		if err := tx.QueryRow(ctx, orgDeletionMembershipCountSQL, orgUUID).Scan(&remaining); err != nil {
			return fmt.Errorf("count memberships: %w", err)
		}
		if remaining > 0 {
			return fmt.Errorf("%w: %d", errOrgDeletionMembershipsRemain, remaining)
		}
	}

	if _, err := tx.Exec(ctx,
		`UPDATE scheduled_jobs SET status = $2, is_running = false, next_run_at = NULL, updated_at = $3 WHERE org_id = $1`,
		orgIDStr, jobStatusDisabled, h.now()); err != nil {
		return fmt.Errorf("disable scheduled_jobs: %w", err)
	}

	deleted := map[string]int64{}
	for _, target := range orgDeletionTargets {
		if result.postgresTableCount[target.Table] == 0 || (h.authTablesReduced && target.Table == "memberships") {
			continue
		}
		tag, err := tx.Exec(ctx, target.deleteSQL(), target.bindValue(orgUUID, orgIDStr))
		if err != nil {
			return fmt.Errorf("delete %s: %w", target.Table, err)
		}
		deleted[target.Table] = tag.RowsAffected()
	}

	// The durable record (CHAOS-11730) is written only by the run that deleted the organization row, and commits with the
	// purge or not at all: a failed insert deletes nothing. A repeat or an unknown id deletes no organization row: no record.
	if result.run.id == uuid.Nil {
		result.run = h.orgDeletionRunFor(ctx)
	}
	if deleted["organizations"] == 1 {
		args, err := h.orgDeletionPostgresRecordArgs(result.run, orgUUID, deleted, result)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, orgDeletionRecordPostgresSQL, args...); err != nil {
			return fmt.Errorf("record: %w", err)
		}
		result.run.postgresRecorded = true
	}

	return tx.Commit(ctx)
}

// orgDeletionPurgeClickHouse counts and (not dry_run) deletes the org's rows
// in every table the preflight discovered live from system.columns (the
// accepted divergence from org_deletion.py's static regex-parse of migration
// files -- see this file's package doc comment). The count is reported only:
// a real delete runs ALTER DELETE on every table, also one that counts 0 (a
// row policy can hide rows from SELECT that ALTER DELETE still reaches). A
// table whose count or delete fails does not stop the others; the failed
// tables come back as an *orgDeletionIncompleteError, never as a warning in a
// success.
func (h *handlers) orgDeletionPurgeClickHouse(ctx context.Context, ch *orgDeletionClickHouse, orgIDStr string, dryRun bool, result *orgDeletionResult) error {
	// mutations_sync=2 makes each ALTER TABLE DELETE below block until
	// ClickHouse has actually applied it, rather than merely queuing an
	// async mutation -- same synchronous-write discipline
	// internal/providersync's own ClickHouse ALTER TABLE DELETE callers
	// already use (linear_pseudo_project_cleanup.go,
	// linear_stale_project_ownership_cleanup.go). Without this, a 200
	// response here proves nothing about whether the rows are actually
	// gone: a codex-review round on this PR reproduced target rows
	// surviving a "successful" delete by pausing merges on the seeded
	// table and observing the response return before the mutation applied.
	syncCtx := clickhouse.Context(ctx, clickhouse.WithSettings(orgDeletionMutationSettings()))

	var failed []string
	var first error
	fail := func(table string, err error) {
		if len(failed) > 0 && failed[len(failed)-1] == table {
			return
		}
		failed = append(failed, table)
		if first == nil {
			first = fmt.Errorf("%s: %w", table, err)
		}
	}
	var fed []ChTable
	for _, t := range ch.tables {
		condition, bind := orgDeletionCondition(t, orgIDStr)
		var count uint64
		countRow := ch.conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM `%s` WHERE %s", t.Name, condition), bind)
		if err := countRow.Scan(&count); err != nil {
			fail(t.Name, err)
		} else {
			result.clickhouseTables = append(result.clickhouseTables, t.Name)
			result.clickhouseCount[t.Name] = int64(count)
			result.clickhouseTotal += int64(count)
		}
		if dryRun {
			continue
		}
		if _, ok := orgDeletionRefreshFedTables[t.Name]; ok {
			fed = append(fed, t)
			continue
		}
		if err := ch.conn.Exec(syncCtx, fmt.Sprintf("ALTER TABLE `%s` DELETE WHERE %s", t.Name, condition), bind); err != nil {
			fail(t.Name, err)
		}
		if orgDeletionDeleteHook != nil {
			orgDeletionDeleteHook(ctx, t.Name, 0)
		}
	}
	if incomplete := orgDeletionPurgeRefreshFed(ctx, syncCtx, ch, fed, orgIDStr); incomplete != nil {
		for _, table := range incomplete.tables {
			fail(table, incomplete.err)
		}
	}
	if len(failed) > 0 {
		return &orgDeletionIncompleteError{tables: failed, err: first}
	}
	return nil
}

// orgDeletionDeleteHook, when a test sets it, runs after each ALTER DELETE of
// the ClickHouse purge with the table and the pass: 0 in the table loop, n for
// the n-th delete of a refresh-fed table.
var orgDeletionDeleteHook func(ctx context.Context, table string, pass int)

// orgDeletionCondition is a table's org_id predicate and its bind value.
func orgDeletionCondition(t ChTable, orgIDStr string) (string, any) {
	if IsUUIDColumnType(t.OrgIDType) {
		return "org_id = toUUID(?)", orgIDStr
	}
	return "org_id = ?", orgIDStr
}

// orgDeletionRefreshFedTables names each org table that a refreshable view
// fills from other org tables, directly or through a view that copies the
// refreshable view's target: table -> the refreshable view. A refresh that runs
// while the organization's source rows are being deleted writes the
// organization's rows again (built again while a source row is left, marked
// gone after the last one goes), so these tables are deleted after every other
// table, and again after any refresh that may have read them, until a
// read-back finds no row of the organization.
var orgDeletionRefreshFedTables = map[string]string{
	"project_team_ownership_groups_current": "project_team_ownership_groups_refresh",
	"project_team_ownership_groups_log":     "project_team_ownership_groups_refresh",
}

// orgDeletionRefreshFedPasses is how many wait, delete, wait and read-back
// passes follow the first delete of the refresh-fed tables before rows still
// there make the purge incomplete.
const orgDeletionRefreshFedPasses = 3

var (
	orgDeletionRefreshPollStep  = time.Second
	orgDeletionRefreshPollBound = 5 * time.Minute
)

// orgDeletionRefreshViews is the sorted set of refreshable views that fill the
// discovered tables.
func orgDeletionRefreshViews(tables []ChTable) []string {
	set := map[string]bool{}
	for _, t := range tables {
		if view, ok := orgDeletionRefreshFedTables[t.Name]; ok {
			set[view] = true
		}
	}
	views := make([]string, 0, len(set))
	for view := range set {
		views = append(views, view)
	}
	sort.Strings(views)
	return views
}

// orgDeletionRefreshRunning counts the views whose refresh runs now on any
// replica. RefreshState (ClickHouse src/Storages/MaterializedView/RefreshTask.h)
// is Disabled, Scheduling, Scheduled, WaitingForDependencies,
// MissingDependencies, Running or RunningOnAnotherReplica; only the last two
// execute the view's query. A view with no row (a database below its
// migration) runs no refresh.
func orgDeletionRefreshRunning(ctx context.Context, conn driver.Conn, views []string) (uint64, error) {
	var running uint64
	err := conn.QueryRow(ctx,
		"SELECT count() FROM system.view_refreshes WHERE database = currentDatabase() AND view IN ? AND status IN ('Running', 'RunningOnAnotherReplica')",
		views).Scan(&running)
	return running, err
}

// orgDeletionWaitRefreshes returns when no refresh of the views runs. SYSTEM
// WAIT VIEW is not used: it fails when the view's previous refresh failed,
// which says nothing about this organization.
func orgDeletionWaitRefreshes(ctx context.Context, ch *orgDeletionClickHouse, views []string) error {
	read := ch.refreshRunning
	if read == nil {
		read = orgDeletionRefreshRunning
	}
	deadline := time.Now().Add(orgDeletionRefreshPollBound)
	for {
		running, err := read(ctx, ch.conn, views)
		if err != nil {
			return fmt.Errorf("read the refresh state of %s: %w", strings.Join(views, ", "), err)
		}
		if running == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("a refresh of %s still runs after %s", strings.Join(views, ", "), orgDeletionRefreshPollBound)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(orgDeletionRefreshPollStep):
		}
	}
}

// orgDeletionPurgeRefreshFed deletes the organization's rows of the
// refresh-fed tables after every other table is purged. Every ALTER DELETE has
// applied when it returns (mutations_sync), so after the first delete only a
// refresh that read the tables before it can write the organization's rows
// again. Each pass waits until no refresh of the views runs, deletes, waits
// again and counts the organization's rows: 0 is final, as no source row and
// no live group row of the organization is left for a later refresh to build
// or mark gone. Rows still there after the last pass make the purge
// incomplete, by table: never a silent leftover.
func orgDeletionPurgeRefreshFed(ctx, syncCtx context.Context, ch *orgDeletionClickHouse, tables []ChTable, orgIDStr string) *orgDeletionIncompleteError {
	if len(tables) == 0 {
		return nil
	}
	views := orgDeletionRefreshViews(tables)
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		names = append(names, t.Name)
	}
	deleteAll := func(pass int) *orgDeletionIncompleteError {
		for _, t := range tables {
			condition, bind := orgDeletionCondition(t, orgIDStr)
			if err := ch.conn.Exec(syncCtx, fmt.Sprintf("ALTER TABLE `%s` DELETE WHERE %s", t.Name, condition), bind); err != nil {
				return &orgDeletionIncompleteError{tables: []string{t.Name}, err: err}
			}
			if orgDeletionDeleteHook != nil {
				orgDeletionDeleteHook(ctx, t.Name, pass)
			}
		}
		return nil
	}
	if incomplete := deleteAll(1); incomplete != nil {
		return incomplete
	}
	var left, counts []string
	for pass := 2; pass <= 1+orgDeletionRefreshFedPasses; pass++ {
		if err := orgDeletionWaitRefreshes(ctx, ch, views); err != nil {
			return &orgDeletionIncompleteError{tables: names, err: err}
		}
		if incomplete := deleteAll(pass); incomplete != nil {
			return incomplete
		}
		if err := orgDeletionWaitRefreshes(ctx, ch, views); err != nil {
			return &orgDeletionIncompleteError{tables: names, err: err}
		}
		left, counts = nil, nil
		for _, t := range tables {
			condition, bind := orgDeletionCondition(t, orgIDStr)
			var count uint64
			if err := ch.conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM `%s` WHERE %s", t.Name, condition), bind).Scan(&count); err != nil {
				return &orgDeletionIncompleteError{tables: []string{t.Name}, err: err}
			}
			if count > 0 {
				left = append(left, t.Name)
				counts = append(counts, fmt.Sprintf("%s=%d", t.Name, count))
			}
		}
		if len(left) == 0 {
			return nil
		}
	}
	return &orgDeletionIncompleteError{tables: left, err: fmt.Errorf(
		"rows of the organization are still there after %d deletes (%s): a refresh of %s kept writing them",
		1+orgDeletionRefreshFedPasses, strings.Join(counts, ", "), strings.Join(views, ", "))}
}

// orgDeletionMutationSettings: 2 waits for every replica, so a 200 means the
// rows are gone for reads on any replica.
func orgDeletionMutationSettings() clickhouse.Settings {
	return clickhouse.Settings{"mutations_sync": "2"}
}

// ChTable is one org_id-bearing ClickHouse table, as
// DiscoverClickHouseOrgTables finds it.
type ChTable struct{ Name, OrgIDType string }

// DiscoverClickHouseOrgTables is the live table-discovery half of the
// CHAOS-6306 named divergence from org_deletion.py's static regex-parse of
// migration files (see this file's package doc comment): every table in
// the connected database carrying a column literally named org_id, read
// straight from system.columns rather than duplicated as a second,
// hand-maintained list. It is exported and is the ONE place this query is
// written -- both the org deletion preflight and the live table-set
// agreement oracle (orgdeletion_clickhouse_oracle_test.go, package
// admin_test) call it, so a test asserting the two discovery mechanisms
// agree is never quietly comparing itself.
func DiscoverClickHouseOrgTables(ctx context.Context, conn driver.Conn) ([]ChTable, error) {
	// A plain VIEW (engine = 'View') has no storage of its own -- it is a
	// saved SELECT over another table this query already discovers
	// directly. A MaterializedView is excluded too: verified live against
	// this repo's actual schema (git_blame_dirty_paths_mv, currently the
	// only live MV any migration creates), ClickHouse flatly refuses
	// ALTER TABLE ... DELETE against a MATERIALIZED VIEW object --
	// "MATERIALIZED VIEW targets existing table X. Execute the statement
	// directly on it." (error 80) -- so it can never be a real purge
	// target by its own name; the table it feeds (git_blame_dirty_paths
	// here) already carries its own org_id column and is discovered and
	// purged directly, so nothing is left unpurged by excluding the MV.
	rows, err := conn.Query(ctx,
		`SELECT c.table, c.type FROM system.columns AS c
		 JOIN system.tables AS t ON t.database = c.database AND t.name = c.table
		 WHERE c.database = currentDatabase() AND c.name = 'org_id' AND t.engine NOT IN ('View', 'MaterializedView')
		 ORDER BY c.table`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []ChTable
	for rows.Next() {
		var t ChTable
		if err := rows.Scan(&t.Name, &t.OrgIDType); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	return tables, rows.Err()
}

// IsUUIDColumnType reports whether a ClickHouse column type string names
// UUID (its own type, or a Nullable(UUID)/LowCardinality(UUID) wrapper).
// Exported so a test can bind the same way orgDeletionPurgeClickHouse does,
// never a second hand-authored copy of this rule.
func IsUUIDColumnType(chType string) bool {
	for i := 0; i+4 <= len(chType); i++ {
		if chType[i:i+4] == "UUID" {
			return true
		}
	}
	return false
}
