//go:build integration

package admin

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

// deletionRecord is one org_deletion_records row as the cells read it (NULL as "", -1 or false).
type deletionRecord struct {
	runID, source, actor, auditLogs string
	orgRowDeleted                   bool
	failedTables                    int
}

// deletionRecords are the rows of one deleted organization, by event.
func deletionRecords(ctx context.Context, t *testing.T, pool *pgxpool.Pool, org uuid.UUID) map[string]deletionRecord {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT event, run_id::text, source, COALESCE(actor_user_id::text, ''),
COALESCE(postgres_rows->>'audit_logs', ''), COALESCE(org_row_deleted, false), COALESCE(clickhouse_failed_tables, -1)
FROM org_deletion_records WHERE deleted_org_id = $1`, org)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]deletionRecord{}
	for rows.Next() {
		var event string
		var record deletionRecord
		if err := rows.Scan(&event, &record.runID, &record.source, &record.actor, &record.auditLogs, &record.orgRowDeleted, &record.failedTables); err != nil {
			t.Fatal(err)
		}
		if _, twice := out[event]; twice {
			t.Fatalf("two %s rows for one delete", event)
		}
		out[event] = record
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// CHAOS-11730 on real PostgreSQL and ClickHouse: the route deletes the organization and its audit_logs rows, and the
// organization's deletion record stays: one postgres_purged row (the acting superuser, the 2 audit_logs rows deleted, the
// organization row deleted) and one clickhouse_purged row of the same run.
func TestOrgDeletionRouteLeavesADeletionRecordThatOutlivesTheOrganization(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	pg, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, pg.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pgschema.Apply(ctx, t, pool)
	ch, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ch.Close(context.Background()) })
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(ch.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.Exec(ctx, `CREATE TABLE record_probe (org_id String, n UInt8) ENGINE = MergeTree ORDER BY org_id`); err != nil {
		t.Fatal(err)
	}
	super := uuid.New()
	pgseed.User(ctx, t, pool, super.String())
	org := uuid.New()
	pgseed.Org(ctx, t, pool, org.String(), "community")
	pgseed.Membership(ctx, t, pool, uuid.NewString(), super.String(), org.String(), "owner")
	for range 2 {
		if _, err := pool.Exec(ctx, `INSERT INTO audit_logs (id, org_id, action, resource_type, resource_id, changes, request_metadata, status, created_at)
VALUES ($1, $2, 'record-probe', 'organization', $3, '{}'::json, '{}'::json, 'success', now())`, uuid.New(), org, org.String()); err != nil {
			t.Fatal(err)
		}
	}
	if err := conn.Exec(ctx, `INSERT INTO record_probe VALUES (?, 1)`, org.String()); err != nil {
		t.Fatal(err)
	}

	h := &handlers{store: pgStore{Pool: pool, Now: time.Now}, logger: slog.New(slog.DiscardHandler), clickHouseDSN: ch.URI}
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/admin/orgs/"+org.String(), nil)
	request = request.WithContext(policy.WithUser(request.Context(), &policy.User{IsSuperuser: true, UserID: super.String(), ID: super}))
	request.SetPathValue("org_id", org.String())
	recorder := httptest.NewRecorder()
	h.deleteOrganization(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", recorder.Code, recorder.Body.String())
	}

	var orgs, audits int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM organizations WHERE id = $1), (SELECT count(*) FROM audit_logs WHERE org_id = $1)`, org).
		Scan(&orgs, &audits); err != nil {
		t.Fatal(err)
	}
	if orgs != 0 || audits != 0 {
		t.Fatalf("after the delete: %d organization rows, %d audit_logs rows; want 0 and 0", orgs, audits)
	}
	records := deletionRecords(ctx, t, pool, org)
	pgRecord, pgOK := records["postgres_purged"]
	chRecord, chOK := records["clickhouse_purged"]
	if len(records) != 2 || !pgOK || !chOK {
		t.Fatalf("records %+v, want one postgres_purged and one clickhouse_purged row", records)
	}
	if pgRecord.source != "route" || pgRecord.actor != super.String() || !pgRecord.orgRowDeleted || pgRecord.auditLogs != "2" {
		t.Errorf("postgres_purged row %+v, want source route, actor %s, the organization row and 2 audit_logs rows deleted", pgRecord, super)
	}
	if chRecord.runID != pgRecord.runID || chRecord.actor != super.String() || chRecord.failedTables != 0 {
		t.Errorf("clickhouse_purged row %+v, want run %s, actor %s, 0 failed tables", chRecord, pgRecord.runID, super)
	}

	// A repeat of the complete delete, and a delete of an id that never existed, remove nothing and write no record.
	unknown := uuid.New()
	for _, id := range []uuid.UUID{org, unknown} {
		request := httptest.NewRequest(http.MethodDelete, "/api/v1/admin/orgs/"+id.String(), nil)
		request = request.WithContext(policy.WithUser(request.Context(), &policy.User{IsSuperuser: true, UserID: super.String(), ID: super}))
		request.SetPathValue("org_id", id.String())
		recorder := httptest.NewRecorder()
		h.deleteOrganization(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("delete of %s again: %d %s", id, recorder.Code, recorder.Body.String())
		}
	}
	if got := deletionRecords(ctx, t, pool, org); len(got) != 2 || got["postgres_purged"] != pgRecord || got["clickhouse_purged"] != chRecord {
		t.Errorf("after the repeat: records %+v, want the first run's two rows only", got)
	}
	if got := deletionRecords(ctx, t, pool, unknown); len(got) != 0 {
		t.Errorf("a delete of an id that never existed wrote records: %+v", got)
	}
}

// The purge as the api role under the reduced grant (CHAOS-10867) writes the record with the INSERT the posture grants,
// and the role can neither change nor remove a record.
func TestOrgPurgeAsTheReducedAPIRoleWritesTheDeletionRecord(t *testing.T) {
	ctx, pool := startOrgsDB(t)
	runtime := reducedAPIManifestPool(ctx, t, pool)
	h := &handlers{store: pgStore{Pool: runtime, Now: time.Now}, authTablesReduced: true}
	org := seedOrg(ctx, t, pool, true)
	if err := h.orgDeletionPurgePostgres(ctx, org, org.String(), &orgDeletionResult{postgresTableCount: map[string]int64{"organizations": 1}}); err != nil {
		t.Fatalf("purge as the reduced api role: %v", err)
	}
	records := deletionRecords(ctx, t, pool, org)
	record, ok := records["postgres_purged"]
	if len(records) != 1 || !ok || !record.orgRowDeleted || record.source != "route" {
		t.Fatalf("records %+v, want one postgres_purged row with the organization row deleted", records)
	}
	// The ClickHouse recovery read runs as the api role: the run has no clickhouse_purged row yet, so it is the open run.
	var open uuid.UUID
	if err := runtime.QueryRow(ctx, orgDeletionOpenRunSQL, org).Scan(&open); err != nil || open.String() != record.runID {
		t.Errorf("open run as the api role: %s, %v; want %s", open, err, record.runID)
	}
	for _, statement := range []string{
		`UPDATE org_deletion_records SET source = 'cli' WHERE deleted_org_id = $1`,
		`DELETE FROM org_deletion_records WHERE deleted_org_id = $1`,
	} {
		_, err := runtime.Exec(ctx, statement, org)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Errorf("%s as the api role: err = %v, want insufficient_privilege (42501)", statement, err)
		}
	}
}

// A record that cannot be written (here a planted CHECK refuses every row) fails the purge in its transaction: the
// organization row stays and no record is left.
func TestOrgDeletionRecordFailureRollsBackThePurge(t *testing.T) {
	ctx, pool := startOrgsDB(t)
	if _, err := pool.Exec(ctx, `ALTER TABLE org_deletion_records ADD CONSTRAINT ck_planted_refuse_every_row CHECK (false) NOT VALID`); err != nil {
		t.Fatalf("plant the refusing check: %v", err)
	}
	h := &handlers{store: pgStore{Pool: pool, Now: time.Now}}
	org := seedOrg(ctx, t, pool, true)
	err := h.orgDeletionPurgePostgres(ctx, org, org.String(), &orgDeletionResult{postgresTableCount: map[string]int64{"organizations": 1}})
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatalf("purge with a refused record: err = %v, want check_violation (23514)", err)
	}
	var orgs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM organizations WHERE id = $1`, org).Scan(&orgs); err != nil {
		t.Fatal(err)
	}
	if records := deletionRecords(ctx, t, pool, org); orgs != 1 || len(records) != 0 {
		t.Fatalf("after the failed purge: %d organization rows, records %+v; want 1 and none", orgs, records)
	}
}
