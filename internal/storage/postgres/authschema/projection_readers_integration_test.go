//go:build integration

package authschema

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func projectionOptions(env *authFixture, readers ...string) Options {
	options := readerOptions(env)
	options.ProjectionReaderRoles = readers
	return options
}

func projectionViolations(t *testing.T, ctx context.Context, env *authFixture, readers ...string) []Violation {
	t.Helper()
	conn, err := env.migration.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	found, err := VerifyRuntimePosture(ctx, conn.Conn(), projectionOptions(env, readers...))
	if err != nil {
		t.Fatalf("VerifyRuntimePosture: %v", err)
	}
	return found
}

// A projection reader (the worker login that runs the acr and External Push reconciles) may SELECT exactly the eight columns of the
// credential projection the reader needs, column-level, and nothing else in the auth schema: it reads no other
// table, no other column, and cannot write, truncate or create (CHAOS-11199, CHAOS-10897).
func TestProjectionReaderRolesReadExactlyTheProjectionColumns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	reader, pool := newSessionReader(t, ctx, env, "auth_projection_reader")
	if _, err := Apply(ctx, env.migration, projectionOptions(env, reader)); err != nil {
		t.Fatalf("Apply with a projection reader: %v", err)
	}
	if err := readerStatement(ctx, pool, `SELECT domain_owner, organization_id, external_reference, revision, status, expires_at, scopes, source_id
		FROM auth.credential_projection WHERE domain_owner = 'acr' ORDER BY external_reference`); err != nil {
		t.Fatalf("the reader cannot read its columns: %v", err)
	}
	for _, refused := range []string{
		`SELECT fingerprint FROM auth.credential_projection`,
		`SELECT terminal_at FROM auth.credential_projection`,
		`SELECT principal_id FROM auth.credential_projection`,
		`SELECT owner_subject FROM auth.credential_projection`,
		`SELECT * FROM auth.credential_projection`,
		`SELECT id FROM auth.sessions`,
		`SELECT id FROM auth.principals`,
		`SELECT 1 FROM auth.credential_projection_digest`,
		`SELECT 1 FROM auth.credential_registry`,
		`SELECT 1 FROM auth.projection_retry`,
		`INSERT INTO auth.credential_projection (domain_owner) VALUES ('acr')`,
		`UPDATE auth.credential_projection SET status = 'revoked'`,
		`DELETE FROM auth.credential_projection`,
		`TRUNCATE auth.credential_projection`,
		`CREATE TABLE auth.reader_made (id int)`,
	} {
		if err := readerStatement(ctx, pool, refused); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Errorf("%s as the reader: err = %v, want permission denied", refused, err)
		}
	}
	var tableGrants int
	if err := env.admin.QueryRow(ctx, `SELECT count(*) FROM information_schema.role_table_grants
		WHERE grantee = $1 AND table_schema = $2`, reader, env.schema).Scan(&tableGrants); err != nil {
		t.Fatal(err)
	}
	if tableGrants != 0 {
		t.Errorf("the reader holds %d table-level grants in the auth schema, want 0", tableGrants)
	}
	rows, err := env.admin.Query(ctx, `SELECT table_name || '.' || column_name || ':' || privilege_type
		FROM information_schema.column_privileges WHERE grantee = $1 AND table_schema = $2 ORDER BY 1`, reader, env.schema)
	if err != nil {
		t.Fatal(err)
	}
	var columns []string
	for rows.Next() {
		var entry string
		if err := rows.Scan(&entry); err != nil {
			t.Fatal(err)
		}
		columns = append(columns, entry)
	}
	rows.Close()
	want := "credential_projection.domain_owner:SELECT,credential_projection.expires_at:SELECT,credential_projection.external_reference:SELECT," +
		"credential_projection.organization_id:SELECT,credential_projection.revision:SELECT,credential_projection.scopes:SELECT," +
		"credential_projection.source_id:SELECT,credential_projection.status:SELECT"
	if strings.Join(columns, ",") != want {
		t.Errorf("the reader's column grants = %v, want %s", columns, want)
	}
	if found := projectionViolations(t, ctx, env, reader); len(found) != 0 {
		t.Fatalf("posture after Apply: %s", describe(found))
	}

	quoted := Quote(mustValidatedIdentifier(reader))
	for _, widen := range []string{
		fmt.Sprintf(`GRANT SELECT (fingerprint) ON auth.credential_projection TO %s`, quoted),
		fmt.Sprintf(`GRANT SELECT ON auth.credential_projection_digest TO %s`, quoted),
		fmt.Sprintf(`GRANT UPDATE (status) ON auth.credential_projection TO %s`, quoted),
	} {
		if _, err := env.migration.Exec(ctx, widen); err != nil {
			t.Fatalf("%s: %v", widen, err)
		}
		found := projectionViolations(t, ctx, env, reader)
		if len(found) == 0 || !strings.Contains(describe(found), "projection_reader") {
			t.Errorf("after %s the posture names no projection_reader violation: %s", widen, describe(found))
		}
		if _, err := Apply(ctx, env.migration, projectionOptions(env, reader)); err != nil {
			t.Fatalf("re-apply after %s: %v", widen, err)
		}
		if found := projectionViolations(t, ctx, env, reader); len(found) != 0 {
			t.Errorf("a re-apply did not restore the grant after %s: %s", widen, describe(found))
		}
	}
	if _, err := env.migration.Exec(ctx, fmt.Sprintf(`REVOKE SELECT (status) ON auth.credential_projection FROM %s`, quoted)); err != nil {
		t.Fatal(err)
	}
	if found := projectionViolations(t, ctx, env, reader); !strings.Contains(describe(found), "missing grant") {
		t.Errorf("a missing declared column is not named: %s", describe(found))
	}
}

// The runtime role keeps its own grants and the reader grant is not given to it.
func TestProjectionReaderGrantLeavesTheRuntimeRoleAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	reader, _ := newSessionReader(t, ctx, env, "auth_projection_reader")
	if _, err := Apply(ctx, env.migration, projectionOptions(env, reader)); err != nil {
		t.Fatal(err)
	}
	var can bool
	if err := env.admin.QueryRow(ctx, `SELECT has_table_privilege($1, 'auth.credential_projection', 'INSERT, UPDATE, SELECT')`, env.runtimeRole).Scan(&can); err != nil || !can {
		t.Fatalf("the runtime role lost its projection grants: %v %v", can, err)
	}
	var readerCan bool
	if err := env.admin.QueryRow(ctx, `SELECT has_table_privilege($1, 'auth.credential_projection', 'INSERT') OR has_table_privilege($1, 'auth.credential_projection', 'UPDATE') OR has_table_privilege($1, 'auth.credential_projection', 'DELETE') OR has_table_privilege($1, 'auth.credential_projection', 'SELECT')`, reader).Scan(&readerCan); err != nil || readerCan {
		t.Fatalf("the reader holds a table-level privilege: %v %v", readerCan, err)
	}
}

func TestPresentReadsKeepsOnlyTablesThatExist(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	got, err := presentReads(ctx, env.admin, env.schema, []ColumnGrant{{Table: "credential_projection"}, {Table: "no_such_table"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Table != "credential_projection" {
		t.Fatalf("presentReads = %+v", got)
	}
}

// Cell A: a session reader moved to the projection readers in one run loses its platform role read. Without the
// acknowledgement the run is refused, names the 6 lost platform columns by the reader and changes nothing.
func TestSessionReaderMovedToProjectionReadersNamesItsLostPlatformRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	reader, pool := newSessionReader(t, ctx, env, "auth_moved_reader")
	if _, err := Apply(ctx, env.migration, platformReaderOptions(env, true, reader)); err != nil {
		t.Fatalf("Apply with the session reader and the platform roles switch on: %v", err)
	}
	if err := readerStatement(ctx, pool, platformReadStatement); err != nil {
		t.Fatalf("setup: the session reader cannot read the platform roles: %v", err)
	}

	moved := projectionOptions(env, reader)
	moved.PlatformRolesOwned = true
	_, err := Apply(ctx, env.migration, moved)
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("moving %s to the projection readers: err = %v, want a narrowing refusal that names its 6 platform reads", reader, err)
	}
	var want []string
	for _, lost := range [][2]string{
		{"platform_role_assignments", "expires_at"}, {"platform_role_assignments", "principal_id"}, {"platform_role_assignments", "role_key"},
		{"principals", "disabled_at"}, {"principals", "id"}, {"principals", "kind"},
	} {
		want = append(want, grantLine(GrantRecord{Kind: "column", Object: lost[0], Column: lost[1], Privilege: "SELECT"}))
	}
	slices.Sort(want)
	if got := lostOf(narrowed, reader); !slices.Equal(got, want) {
		t.Errorf("the refusal's lost grants of %s:\n got %v\nwant %v", reader, got, want)
	}
	if err := readerStatement(ctx, pool, platformReadStatement); err != nil {
		t.Errorf("the refused run changed the platform role read, want it kept: %v", err)
	}

	moved.AcknowledgeNarrowing = narrowed.Digest
	if _, err := Apply(ctx, env.migration, moved); err != nil {
		t.Fatalf("Apply with the acknowledgement: %v, want no error", err)
	}
	wantPermissionDenied(t, ctx, readerStatement(ctx, pool, platformReadStatement), "the moved reader reads the platform roles")
	moved.AcknowledgeNarrowing = ""
	if _, err := Apply(ctx, env.migration, moved); err != nil {
		t.Fatalf("re-apply of the moved reader without an acknowledgement: %v, want no second narrowing", err)
	}
	if found := readerViolationsWith(t, ctx, env, moved); len(found) != 0 {
		t.Errorf("posture after the move: %s, want no violation", describe(found))
	}
}

// Cell B: a workload reader moved to the projection readers in one run loses its workload registry read. Without the
// acknowledgement the run is refused and names the 7 lost registry columns by the reader.
func TestWorkloadReaderMovedToProjectionReadersNamesItsLostRegistryRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	reader, pool := newSessionReader(t, ctx, env, "auth_moved_reader")
	options := readerOptions(env, reader)
	options.WorkloadReaderRoles = []string{reader}
	if _, err := Apply(ctx, env.migration, options); err != nil {
		t.Fatalf("Apply with the session reader as the workload reader: %v", err)
	}
	if err := readerStatement(ctx, pool, formerReaderRegistry); err != nil {
		t.Fatalf("setup: the workload reader cannot read the registry: %v", err)
	}

	moved := projectionOptions(env, reader)
	_, err := Apply(ctx, env.migration, moved)
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("moving %s to the projection readers: err = %v, want a narrowing refusal that names its 7 registry reads", reader, err)
	}
	var want []string
	for _, lost := range [][2]string{
		{"workloads", "audiences"}, {"workloads", "disabled_at"}, {"workloads", "name"}, {"workloads", "organization_id"},
		{"workloads", "principal_id"}, {"principals", "disabled_at"}, {"principals", "id"},
	} {
		want = append(want, grantLine(GrantRecord{Kind: "column", Object: lost[0], Column: lost[1], Privilege: "SELECT"}))
	}
	slices.Sort(want)
	if got := lostOf(narrowed, reader); !slices.Equal(got, want) {
		t.Errorf("the refusal's lost grants of %s:\n got %v\nwant %v", reader, got, want)
	}
	if err := readerStatement(ctx, pool, formerReaderRegistry); err != nil {
		t.Errorf("the refused run changed the registry read, want it kept: %v", err)
	}

	moved.AcknowledgeNarrowing = narrowed.Digest
	if _, err := Apply(ctx, env.migration, moved); err != nil {
		t.Fatalf("Apply with the acknowledgement: %v, want no error", err)
	}
	wantPermissionDenied(t, ctx, readerStatement(ctx, pool, formerReaderRegistry), "the moved reader reads the registry")
	if found := projectionViolations(t, ctx, env, reader); len(found) != 0 {
		t.Errorf("posture after the move: %s, want no violation", describe(found))
	}
}
