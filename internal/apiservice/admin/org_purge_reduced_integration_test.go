//go:build integration

package admin

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// reducedAPIManifestPool connects as a new login that holds exactly the api role's table and column manifest under the reduced
// grant (AUTH_PROXY_ORG_PROVISIONING with AUTH_USERS_OWNED): what the River step grants then.
func reducedAPIManifestPool(ctx context.Context, t *testing.T, admin *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	role := "api_org_reduced_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	password := uuid.NewString()
	statements := []string{fmt.Sprintf(`CREATE ROLE %s LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '%s'`, role, password)}
	posture := postgres.ReducedOrgAuthPosture(postgres.APIPosture(true))
	for _, table := range posture.RequiredTables {
		if slices.Contains(posture.RetiredTables, table.TableName) {
			continue
		}
		privileges := []string{"SELECT"}
		if table.AllowInsert {
			privileges = append(privileges, "INSERT")
		}
		if table.AllowUpdate {
			privileges = append(privileges, "UPDATE")
		}
		if table.AllowDelete {
			privileges = append(privileges, "DELETE")
		}
		statements = append(statements, fmt.Sprintf(`GRANT %s ON public.%s TO %s`, strings.Join(privileges, ", "), table.TableName, role))
	}
	for _, column := range posture.ColumnScoped {
		statements = append(statements, fmt.Sprintf(`GRANT %s (%s) ON public.%s TO %s`, column.Privilege, column.ColumnName, column.TableName, role))
	}
	for _, statement := range statements {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatalf("role fixture: %v", err)
		}
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP OWNED BY "+role)
		_, _ = admin.Exec(context.Background(), "DROP ROLE IF EXISTS "+role)
	})
	config := admin.Config().Copy()
	config.ConnConfig.User, config.ConnConfig.Password = role, password
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// CHAOS-10867: the REAL org purge as the reduced api role. With no membership row left it succeeds: it takes the organization
// lock, deletes the invite rows and the organization, and touches memberships with a count only. With one row left it answers the
// named refusal and changes nothing.
func TestOrgPurgeAsTheReducedAPIRole(t *testing.T) {
	ctx, pool := startOrgsDB(t)
	runtime := reducedAPIManifestPool(ctx, t, pool)
	h := &handlers{store: pgStore{Pool: runtime, Now: time.Now}, authTablesReduced: true}

	seedInvite := func(org uuid.UUID) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO org_invites (id, org_id, email, token_hash, expires_at)
VALUES ($1, $2, 'purge-reduced@example.invalid', $3, now() + interval '1 day')`, uuid.New(), org, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
	}
	count := func(table string, org uuid.UUID) int {
		t.Helper()
		column := "org_id"
		if table == "organizations" {
			column = "id"
		}
		var n int
		if err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE %s = $1`, table, column), org).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	clean := seedOrg(ctx, t, pool, true)
	seedInvite(clean)
	result := &orgDeletionResult{postgresTableCount: map[string]int64{"org_invites": 1, "organizations": 1}}
	if err := h.orgDeletionPurgePostgres(ctx, clean, clean.String(), result); err != nil {
		t.Fatalf("a purge with no membership row left, as the reduced api role: %v", err)
	}
	for _, table := range []string{"organizations", "org_invites"} {
		if n := count(table, clean); n != 0 {
			t.Errorf("%d %s rows left after the purge", n, table)
		}
	}

	left := seedOrg(ctx, t, pool, true)
	seedInvite(left)
	user := uuid.New()
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO users (id, email, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, $2, true, true, false, 0, now(), now())`, []any{user, "purge-reduced-" + user.String()[:8] + "@example.invalid"}},
		{`INSERT INTO memberships (id, org_id, user_id, role, joined_at, created_at, updated_at)
VALUES ($1, $2, $3, 'member', now(), now(), now())`, []any{uuid.New(), left, user}},
	} {
		if _, err := pool.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	result = &orgDeletionResult{postgresTableCount: map[string]int64{"memberships": 1, "org_invites": 1, "organizations": 1}}
	err := h.orgDeletionPurgePostgres(ctx, left, left.String(), result)
	if !errors.Is(err, errOrgDeletionMembershipsRemain) {
		t.Fatalf("a purge with a membership row left: err = %v, want the named refusal", err)
	}
	for table, want := range map[string]int{"organizations": 1, "org_invites": 1, "memberships": 1} {
		if n := count(table, left); n != want {
			t.Errorf("after the refusal %s has %d rows, want %d (nothing changed)", table, n, want)
		}
	}
}
