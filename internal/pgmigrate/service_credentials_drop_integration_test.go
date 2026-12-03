//go:build integration

package pgmigrate_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate"
)

const dropServiceCredentialsRevision = pgmigrate.DropServiceCredentialsRevision

const (
	credentialRowsQuery = `SELECT concat_ws('|', id, service_name, coalesce(revoked_at::text, '-')) FROM public.internal_service_credentials ORDER BY 1`
	auditRowsQuery      = `SELECT 'isca|' || concat_ws('|', id, coalesce(credential_id::text, '-'), action, outcome) FROM public.internal_service_credential_audits
UNION ALL SELECT 'woa|' || concat_ws('|', id, coalesce(credential_id::text, '-'), action, status) FROM public.worker_operator_audits ORDER BY 1`
	inboundKeysQuery = `SELECT c.conrelid::regclass::text || '|' || c.conname FROM pg_constraint c
WHERE c.contype = 'f' AND c.confrelid = to_regclass('public.internal_service_credentials') ORDER BY 1`
)

// dropFixture is a scratch database at the revision below the drop, the chain through the drop and the notices the
// session received.
type dropFixture struct {
	uri      string
	conn     *pgx.Conn
	baseline pgmigrate.Baseline
	walk     []pgmigrate.ChainFile
	previous string
	notices  []string
}

func newDropFixture(t *testing.T) *dropFixture {
	t.Helper()
	chain, err := pgmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	at := -1
	for i, file := range chain {
		if file.Revision == dropServiceCredentialsRevision {
			at = i
		}
	}
	if at < 1 {
		t.Fatalf("the chain has no revision %s that drops public.internal_service_credentials", dropServiceCredentialsRevision)
	}
	baseline, err := pgmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	f := &dropFixture{baseline: baseline, walk: chain[:at+1], previous: chain[at-1].Revision}
	f.uri = newDownInstance(t).at(t, at)
	config, err := pgx.ParseConfig(f.uri)
	if err != nil {
		t.Fatal(err)
	}
	config.OnNotice = func(_ *pgconn.PgConn, notice *pgconn.Notice) { f.notices = append(f.notices, notice.Message) }
	f.conn, err = pgx.ConnectConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.conn.Close(context.Background()) })
	return f
}

func (f *dropFixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := f.conn.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%v: %s", err, sql)
	}
}

func (f *dropFixture) lines(t *testing.T, query string) string {
	t.Helper()
	rows, err := f.conn.Query(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(got, "\n")
}

// seed writes one credential per entry of revoked, each with one row in both audit tables that names it.
func (f *dropFixture) seed(t *testing.T, revoked ...bool) {
	t.Helper()
	for i, isRevoked := range revoked {
		id := uuid.New()
		var revokedAt any
		if isRevoked {
			revokedAt = time.Now().Add(-time.Hour)
		}
		f.exec(t, `INSERT INTO public.internal_service_credentials (id, service_name, token_hash, token_prefix, scopes, revoked_at, created_at)
VALUES ($1, 'acr', $2, 'svc_drop_cell', '["entitlements:read"]'::json, $3::timestamptz, now())`, id, "hash-drop-cell-"+id.String(), revokedAt)
		f.exec(t, `INSERT INTO public.internal_service_credential_audits (id, credential_id, requested_org_id, action, outcome, created_at)
VALUES (gen_random_uuid(), $1, 'org-drop-cell', 'acr_entitlement_lookup', 'success', now())`, id)
		f.exec(t, `INSERT INTO public.worker_operator_audits (credential_id, principal_type, principal_id, action, resource_type, resource_id,
	reason_code, correlation_id, status, created_at, completed_at)
VALUES ($1, 'service_credential', 'principal-drop-cell', 'jobs.cancel', 'job', 'resource-drop-cell', 'reason', $2, 'succeeded', now(), now())`, id, "corr-drop-cell-"+string(rune('a'+i)))
	}
}

func (f *dropFixture) upgrade() error {
	_, err := pgmigrate.Upgrade(context.Background(), f.conn, f.baseline, f.walk)
	return err
}

func (f *dropFixture) tableExists(t *testing.T) bool {
	t.Helper()
	var exists bool
	if err := f.conn.QueryRow(context.Background(), `SELECT to_regclass('public.internal_service_credentials') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

func (f *dropFixture) auditTableShape(t *testing.T) string {
	t.Helper()
	return f.lines(t, `SELECT c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
WHERE c.relnamespace = 'public'::regnamespace AND c.relname IN ('internal_service_credential_audits', 'worker_operator_audits') AND a.attnum > 0 AND NOT a.attisdropped ORDER BY 1`)
}

func (f *dropFixture) auditKeyCount(t *testing.T) int {
	t.Helper()
	var n int
	if err := f.conn.QueryRow(context.Background(), `SELECT count(*) FROM pg_constraint WHERE contype = 'f'
AND conrelid IN ('public.internal_service_credential_audits'::regclass, 'public.worker_operator_audits'::regclass)`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *dropFixture) requireRefusedWithNothingChanged(t *testing.T, want ...string) {
	t.Helper()
	beforeShape := schemaShape(t, f.uri)
	beforeCredentials, beforeAudits := f.lines(t, credentialRowsQuery), f.lines(t, auditRowsQuery)
	err := f.upgrade()
	if err == nil {
		t.Fatal("the drop ran over a structure it must refuse")
	}
	for _, text := range want {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("error %q does not hold %q", err, text)
		}
	}
	if got := schemaShape(t, f.uri); got != beforeShape {
		t.Fatalf("the refused drop changed the schema:\n%s", shapeDiff(beforeShape, got))
	}
	if !f.tableExists(t) {
		t.Fatal("the refused drop removed the table")
	}
	if got := f.lines(t, credentialRowsQuery); got != beforeCredentials {
		t.Fatalf("the refused drop changed the credential rows:\n got %s\nwant %s", got, beforeCredentials)
	}
	if got := f.lines(t, auditRowsQuery); got != beforeAudits {
		t.Fatalf("the refused drop changed the audit rows:\n got %s\nwant %s", got, beforeAudits)
	}
	if got := alembicVersions(t, f.uri); strings.Join(got, ",") != "0066,"+f.previous {
		t.Fatalf("alembic_version %v after the refused drop, want 0066 and %s", got, f.previous)
	}
}

func TestServiceCredentialsDropKeepsBothAuditTables(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, true, true)
	if got := f.lines(t, inboundKeysQuery); strings.Count(got, "\n") != 1 {
		t.Fatalf("setup: want the two inbound foreign keys, got %q", got)
	}
	beforeAudits, beforeShape := f.lines(t, auditRowsQuery), f.auditTableShape(t)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the drop: %v", err)
	}
	if f.tableExists(t) {
		t.Fatal("public.internal_service_credentials is still there")
	}
	if got := f.lines(t, auditRowsQuery); got != beforeAudits || strings.Count(got, "\n") != 3 {
		t.Fatalf("the audit rows changed:\n got %s\nwant %s", got, beforeAudits)
	}
	if got := f.auditTableShape(t); got != beforeShape {
		t.Fatalf("the audit table columns changed:\n got %s\nwant %s", got, beforeShape)
	}
	if n := f.auditKeyCount(t); n != 0 {
		t.Fatalf("the audit tables still hold %d foreign key(s)", n)
	}
	if got := alembicVersions(t, f.uri); strings.Join(got, ",") != "0066,"+dropServiceCredentialsRevision {
		t.Fatalf("alembic_version %v, want 0066 and %s", got, dropServiceCredentialsRevision)
	}
}

func TestServiceCredentialsDropNoticesTheUnrevokedRows(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, false, false, true)
	beforeAudits := f.lines(t, auditRowsQuery)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the drop over unrevoked rows: %v", err)
	}
	if f.tableExists(t) {
		t.Fatal("public.internal_service_credentials is still there")
	}
	if got := strings.Join(f.notices, "\n"); !strings.Contains(got, "with 2 row(s) where revoked_at IS NULL") {
		t.Fatalf("notices %q, want the count of 2 unrevoked rows", got)
	}
	if got := f.lines(t, auditRowsQuery); got != beforeAudits {
		t.Fatalf("the audit rows changed:\n got %s\nwant %s", got, beforeAudits)
	}
}

func TestServiceCredentialsDropRefusesAnExtraForeignKey(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, true)
	f.exec(t, `CREATE TABLE public.planted_credential_reference (credential_id uuid REFERENCES public.internal_service_credentials (id))`)
	f.requireRefusedWithNothingChanged(t, "foreign key(s) other than the (credential_id) -> (id) key of each audit table", "planted_credential_reference")
}

func TestServiceCredentialsDropRefusesADependentView(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, true)
	f.exec(t, `CREATE VIEW public.planted_credential_view AS SELECT id, service_name FROM public.internal_service_credentials`)
	f.requireRefusedWithNothingChanged(t, "other object(s) depend on it", "planted_credential_view")
}

func TestServiceCredentialsDropFindsTheForeignKeysByLookupNotByName(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, true)
	rows, err := f.conn.Query(context.Background(), `SELECT c.conrelid::regclass::text, c.conname FROM pg_constraint c
WHERE c.contype = 'f' AND c.confrelid = to_regclass('public.internal_service_credentials') ORDER BY 1, 2`)
	if err != nil {
		t.Fatal(err)
	}
	type key struct{ table, name string }
	var keys []key
	for rows.Next() {
		var k key
		if err := rows.Scan(&k.table, &k.name); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(keys) != 2 {
		t.Fatalf("setup: %d inbound foreign keys (%v), want 2", len(keys), err)
	}
	for i, k := range keys {
		f.exec(t, "ALTER TABLE "+k.table+" RENAME CONSTRAINT "+pgx.Identifier{k.name}.Sanitize()+" TO "+pgx.Identifier{"planted_renamed_key_" + string(rune('a'+i))}.Sanitize())
	}
	if err := f.upgrade(); err != nil {
		t.Fatalf("the drop over renamed foreign keys: %v", err)
	}
	if f.tableExists(t) || f.auditKeyCount(t) != 0 {
		t.Fatal("the renamed foreign keys or the table are still there")
	}
}

func TestServiceCredentialsDropRevisionRefusesToGoDown(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, true)
	if err := f.upgrade(); err != nil {
		t.Fatalf("the drop: %v", err)
	}
	before := schemaShape(t, f.uri)
	code, _, stderr := goDowngrade(t, f.uri, f.previous)
	if code == cli.ExitOK || !strings.Contains(stderr, "cannot be reverted") {
		t.Fatalf("downgrade to %s: exit %d stderr %s, want a refusal that names the drop", f.previous, code, stderr)
	}
	if got := schemaShape(t, f.uri); got != before {
		t.Fatalf("the refused downgrade changed the schema:\n%s", shapeDiff(before, got))
	}
}

// An audit table may hold exactly one foreign key to the credential table, (credential_id) -> (id). A second one, a
// duplicate or one on another column, is refused with nothing changed: the drop must not take it along.
func TestServiceCredentialsDropRefusesASecondForeignKeyFromAnAuditTable(t *testing.T) {
	for name, plant := range map[string]string{
		"duplicate": `ALTER TABLE public.worker_operator_audits ADD CONSTRAINT planted_second_credential_key
FOREIGN KEY (credential_id) REFERENCES public.internal_service_credentials (id) ON DELETE SET NULL NOT VALID`,
		"other column": `ALTER TABLE public.internal_service_credential_audits ADD CONSTRAINT planted_second_credential_key
FOREIGN KEY (id) REFERENCES public.internal_service_credentials (id) NOT VALID`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newDropFixture(t)
			f.seed(t, true)
			f.exec(t, plant)
			f.requireRefusedWithNothingChanged(t, "foreign key", "planted_second_credential_key")
		})
	}
}

// A sequence OWNED BY a column of the table depends on it automatically: a plain DROP TABLE would take it along
// silently, so the drop refuses it.
func TestServiceCredentialsDropRefusesAnOwnedSequence(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, true)
	f.exec(t, `CREATE SEQUENCE public.planted_credential_seq OWNED BY public.internal_service_credentials.id`)
	f.requireRefusedWithNothingChanged(t, "other object(s) depend on it", "planted_credential_seq")
}

// A trigger on the table depends on it automatically: a plain DROP TABLE would take it along silently, so the drop
// refuses it.
func TestServiceCredentialsDropRefusesATrigger(t *testing.T) {
	f := newDropFixture(t)
	f.seed(t, true)
	f.exec(t, `CREATE FUNCTION public.planted_credential_touch() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$`)
	f.exec(t, `CREATE TRIGGER planted_credential_trigger BEFORE UPDATE ON public.internal_service_credentials
FOR EACH ROW EXECUTE FUNCTION public.planted_credential_touch()`)
	f.requireRefusedWithNothingChanged(t, "other object(s) depend on it", "planted_credential_trigger")
}

// The upgrade waits for a lock on the credential table while another session renames an audit table and commits. The
// drop resolves the tables only under its own locks, so it refuses and the renamed table keeps its foreign key.
func TestServiceCredentialsDropResolvesTheTablesUnderItsLocks(t *testing.T) {
	ctx := context.Background()
	f := newDropFixture(t)
	f.seed(t, true)
	holder := connect(t, f.uri)
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "LOCK TABLE public.internal_service_credentials IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.upgrade() }()
	watcher := connect(t, f.uri)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var waiting bool
		if err := watcher.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE locktype = 'relation'
AND relation = 'public.internal_service_credentials'::regclass AND NOT granted)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the upgrade never waited for the lock on the credential table")
		}
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE public.worker_operator_audits RENAME TO planted_renamed_audits"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("the upgrade did not end after the lock was released")
	}
	if err == nil {
		t.Fatal("the drop ran after an audit table was renamed while it waited for its lock")
	}
	if !f.tableExists(t) {
		t.Fatal("the refused drop removed the table")
	}
	var keys int
	if err := f.conn.QueryRow(ctx, `SELECT count(*) FROM pg_catalog.pg_constraint WHERE contype = 'f'
AND conrelid = 'public.planted_renamed_audits'::regclass AND confrelid = 'public.internal_service_credentials'::regclass`).Scan(&keys); err != nil {
		t.Fatal(err)
	}
	if keys != 1 {
		t.Fatalf("the renamed audit table holds %d foreign key(s) to the credential table, want 1", keys)
	}
	if got := alembicVersions(t, f.uri); strings.Join(got, ",") != "0066,"+f.previous {
		t.Fatalf("alembic_version %v after the refused drop, want 0066 and %s", got, f.previous)
	}
}
