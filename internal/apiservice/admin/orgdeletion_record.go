package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
)

// The events of an org_deletion_records row (pgmigrate 0170, CHAOS-11730).
const (
	orgDeletionEventPostgresPurged       = "postgres_purged"
	orgDeletionEventClickHousePurged     = "clickhouse_purged"
	orgDeletionEventClickHouseIncomplete = "clickhouse_incomplete"
)

// The sources of an org_deletion_records row: the DELETE route or the operator verb.
const (
	orgDeletionSourceRoute = "route"
	orgDeletionSourceCLI   = "cli"
)

// orgIDWasDeleted is whether an org_deletion_records row names the id: a deleted organization can still hold ClickHouse
// rows, so a create must not reuse its id.
func (s pgStore) orgIDWasDeleted(ctx context.Context, id uuid.UUID) (bool, error) {
	var one int
	err := s.Pool.QueryRow(ctx, `SELECT 1 FROM org_deletion_records WHERE deleted_org_id = $1 LIMIT 1`, id).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// orgDeletionRecordPostgresSQL is the record the purge writes in its own transaction, after its last DELETE.
const orgDeletionRecordPostgresSQL = `INSERT INTO org_deletion_records (id, run_id, deleted_org_id, event, occurred_at, source,
actor_user_id, org_row_deleted, postgres_rows, postgres_total, disabled_jobs, credentials_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`

// orgDeletionRecordClickHouseSQL is the record written after the ClickHouse purge, on its own (Postgres has committed).
const orgDeletionRecordClickHouseSQL = `INSERT INTO org_deletion_records (id, run_id, deleted_org_id, event, occurred_at, source,
actor_user_id, clickhouse_total, clickhouse_tables, clickhouse_failed_tables)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`

// orgDeletionOpenRunSQL is the latest run of the organization whose postgres_purged row has no clickhouse_purged row:
// a run whose ClickHouse purge did not complete. The keys are the record rows, not a ClickHouse count.
const orgDeletionOpenRunSQL = `SELECT p.run_id FROM org_deletion_records AS p
WHERE p.deleted_org_id = $1 AND p.event = 'postgres_purged'
AND NOT EXISTS (SELECT 1 FROM org_deletion_records AS c WHERE c.run_id = p.run_id AND c.event = 'clickhouse_purged')
ORDER BY p.occurred_at DESC LIMIT 1`

// orgDeletionRun is one real delete's record context: the run id ties its rows, the source and actor say who ran it.
// postgresRecorded is set once the purge wrote this run's postgres_purged row (it deleted the organization row).
type orgDeletionRun struct {
	id               uuid.UUID
	source           string
	actor            *uuid.UUID
	postgresRecorded bool
}

// orgDeletionRunFor is the record context of a real delete: the operator verb's actor is the --actor id resolved at the
// deprovision call; the route's is the acting user. No actor is a NULL actor_user_id.
func (h *handlers) orgDeletionRunFor(ctx context.Context) orgDeletionRun {
	run := orgDeletionRun{id: uuid.New(), source: orgDeletionSourceRoute}
	if h.orgDeletionSource != "" {
		run.source = h.orgDeletionSource
	}
	if h.orgDeletionActor != nil && *h.orgDeletionActor != uuid.Nil {
		actor := *h.orgDeletionActor
		run.actor = &actor
	} else if user := policy.UserFrom(ctx); user != nil && user.ID != uuid.Nil {
		actor := user.ID
		run.actor = &actor
	}
	return run
}

// orgDeletionPostgresRecordArgs are orgDeletionRecordPostgresSQL's values: the rows each DELETE of the purge removed.
func (h *handlers) orgDeletionPostgresRecordArgs(run orgDeletionRun, orgUUID uuid.UUID, deleted map[string]int64, result *orgDeletionResult) ([]any, error) {
	var total int64
	for _, rows := range deleted {
		total += rows
	}
	rows, err := json.Marshal(deleted)
	if err != nil {
		return nil, fmt.Errorf("encode the deleted rows: %w", err)
	}
	return []any{uuid.New(), run.id, orgUUID, orgDeletionEventPostgresPurged, h.now(), run.source, run.actor,
		deleted["organizations"] == 1, string(rows), total, result.disabledJobs, result.credentialsDeleted}, nil
}

// recordClickHousePurge writes the ClickHouse outcome of a real delete, under the run that deleted the organization row:
// this run, or else the latest earlier run whose ClickHouse purge did not complete (the repeat that recovers it). A run
// with neither (a repeat of a complete delete, an unknown id) writes nothing. Postgres has committed, so a failure here
// changes nothing the delete answers: it is one ERROR line, and the Postgres record stays.
func (h *handlers) recordClickHousePurge(ctx context.Context, run orgDeletionRun, orgUUID uuid.UUID, result *orgDeletionResult, failedTables int) {
	event := orgDeletionEventClickHousePurged
	if failedTables > 0 {
		event = orgDeletionEventClickHouseIncomplete
	}
	runID := run.id
	if !run.postgresRecorded {
		if err := h.store.Pool.QueryRow(ctx, orgDeletionOpenRunSQL, orgUUID).Scan(&runID); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				h.logger.ErrorContext(ctx, "admin: org deletion record of the clickhouse purge not written",
					"org_id", orgUUID.String(), "event", event, "error", err)
			}
			return
		}
	}
	if _, err := h.store.Pool.Exec(ctx, orgDeletionRecordClickHouseSQL, uuid.New(), runID, orgUUID, event, h.now(), run.source,
		run.actor, result.clickhouseTotal, len(result.clickhouseTables), failedTables); err != nil {
		h.logger.ErrorContext(ctx, "admin: org deletion record of the clickhouse purge not written",
			"org_id", orgUUID.String(), "run_id", runID.String(), "event", event, "error", err)
	}
}
