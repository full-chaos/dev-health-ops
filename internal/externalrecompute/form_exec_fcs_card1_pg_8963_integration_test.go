//go:build integration

package externalrecompute

import "testing"

// DO NOT MERGE. PG-LIVE-1 row P2 (CHAOS-8963): grants of devhealth_api on public.users. The role is server-wide: this
// file creates it when missing and never drops it. Grants are per database; each arm starts with REVOKE ALL and the
// cleanup revokes again. verdict: PASS-TABLE (INSERT and UPDATE table-wide), PASS-COLUMN (all 15 INSERT and all 10
// UPDATE columns), FAIL, STOP-ROLE (no such role).

const (
	card1PG8963Insert15 = "id, email, username, password_hash, full_name, avatar_url, auth_provider, auth_provider_id, " +
		"sso_provider_id, is_active, is_verified, token_version, last_login_at, created_at, updated_at"
	card1PG8963Update10 = "email, username, password_hash, full_name, avatar_url, is_active, is_verified, token_version, " +
		"last_login_at, updated_at"
)

func card1PGRow8963(t *testing.T, h *card1PG) {
	// arm starts one arm: org fixture for G0, role present, no grant on users, revoke again at the end.
	arm := func(t *testing.T) {
		t.Helper()
		h.truncate(t, "public.organizations")
		h.exec(t, "INSERT INTO public.organizations (id, slug, name) VALUES ($1, 'card1-8963-synthetic', 'card1 8963 synthetic')", card1PGOrg)
		h.exec(t, `DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'devhealth_api') THEN
    CREATE ROLE devhealth_api NOLOGIN;
  END IF;
END
$$`)
		h.exec(t, "REVOKE ALL ON public.users FROM devhealth_api")
		t.Cleanup(func() { _, _ = h.pool.Exec(h.ctx, "REVOKE ALL ON public.users FROM devhealth_api") })
	}
	p2 := func(t *testing.T, label string) card1PGResult {
		t.Helper()
		outs := h.run(t, label)
		r, ok := outs["P2"]
		if !ok {
			t.Fatalf("%s: no P2 out", label)
		}
		if len(r.rows) != 1 {
			t.Fatalf("%s: P2 rows = %d, want 1", label, len(r.rows))
		}
		return r
	}

	t.Run("arm_PASS_table", func(t *testing.T) {
		arm(t)
		h.exec(t, "GRANT INSERT, UPDATE ON public.users TO devhealth_api")
		r := p2(t, "8963_PASS_table")
		h.want(t, "8963_PASS_table", r, 0, map[string]string{
			"role_found": "1", "tbl_insert": "true", "tbl_update": "true",
			"owned_insert_cols_held_of_15": "15", "owned_update_cols_held_of_10": "10",
			"is_superuser_writable": "1", "verdict": "PASS-TABLE",
		})
	})

	t.Run("arm_PASS_COL", func(t *testing.T) {
		arm(t)
		h.exec(t, "GRANT INSERT ("+card1PG8963Insert15+"), UPDATE ("+card1PG8963Update10+") ON public.users TO devhealth_api")
		r := p2(t, "8963_PASS_COL")
		h.want(t, "8963_PASS_COL", r, 0, map[string]string{
			"role_found": "1", "tbl_insert": "false", "tbl_update": "false",
			"any_col_insert": "true", "any_col_update": "true",
			"owned_insert_cols_held_of_15": "15", "owned_update_cols_held_of_10": "10",
			"is_superuser_writable": "0", "verdict": "PASS-COLUMN",
		})
	})

	t.Run("arm_FAIL", func(t *testing.T) {
		arm(t)
		r := p2(t, "8963_FAIL")
		h.want(t, "8963_FAIL", r, 0, map[string]string{
			"role_found": "1", "tbl_insert": "false", "tbl_update": "false",
			"any_col_insert": "false", "any_col_update": "false",
			"owned_insert_cols_held_of_15": "0", "owned_update_cols_held_of_10": "0",
			"is_superuser_writable": "0", "verdict": "FAIL",
		})
	})

	t.Run("arm_FAIL_partial_cols", func(t *testing.T) {
		arm(t)
		h.exec(t, "GRANT INSERT (email, username), UPDATE (email) ON public.users TO devhealth_api")
		r := p2(t, "8963_FAIL_partial")
		h.want(t, "8963_FAIL_partial", r, 0, map[string]string{
			"tbl_insert": "false", "tbl_update": "false", "any_col_insert": "true", "any_col_update": "true",
			"owned_insert_cols_held_of_15": "2", "owned_update_cols_held_of_10": "1",
			"is_superuser_writable": "0", "verdict": "FAIL",
		})
	})

	t.Run("mutant_insert_table_only", func(t *testing.T) {
		// INSERT table-wide, no UPDATE: neither PASS arm holds.
		arm(t)
		h.exec(t, "GRANT INSERT ON public.users TO devhealth_api")
		r := p2(t, "8963_mutant_insert_table_only")
		h.want(t, "8963_mutant_insert_table_only", r, 0, map[string]string{
			"tbl_insert": "true", "tbl_update": "false",
			"owned_insert_cols_held_of_15": "15", "owned_update_cols_held_of_10": "0", "verdict": "FAIL",
		})
	})

	t.Run("mutant_update_cols_one_short", func(t *testing.T) {
		// 15 INSERT columns, 9 of the 10 UPDATE columns: the column arm needs every one.
		arm(t)
		h.exec(t, "GRANT INSERT ("+card1PG8963Insert15+"), UPDATE (email, username, password_hash, full_name, avatar_url, "+
			"is_active, is_verified, token_version, last_login_at) ON public.users TO devhealth_api")
		r := p2(t, "8963_mutant_update_cols_one_short")
		h.want(t, "8963_mutant_update_cols_one_short", r, 0, map[string]string{
			"owned_insert_cols_held_of_15": "15", "owned_update_cols_held_of_10": "9", "verdict": "FAIL",
		})
	})

	t.Run("mutant_superuser", func(t *testing.T) {
		arm(t)
		h.exec(t, "GRANT INSERT ("+card1PG8963Insert15+"), UPDATE ("+card1PG8963Update10+", is_superuser) ON public.users TO devhealth_api")
		r := p2(t, "8963_mutant_superuser_update")
		h.want(t, "8963_mutant_superuser_update", r, 0, map[string]string{
			"owned_insert_cols_held_of_15": "15", "owned_update_cols_held_of_10": "10",
			"is_superuser_writable": "1", "verdict": "PASS-COLUMN",
		})
	})

	t.Run("mutant_superuser_insert", func(t *testing.T) {
		arm(t)
		h.exec(t, "GRANT INSERT (is_superuser) ON public.users TO devhealth_api")
		r := p2(t, "8963_mutant_superuser_insert")
		h.want(t, "8963_mutant_superuser_insert", r, 0, map[string]string{
			"owned_insert_cols_held_of_15": "0", "is_superuser_writable": "1", "verdict": "FAIL",
		})
	})

	t.Run("mutant_role_absent", func(t *testing.T) {
		// A role name that does not exist: still ONE row, role_found 0, verdict STOP-ROLE.
		arm(t)
		h.exec(t, "GRANT INSERT, UPDATE ON public.users TO devhealth_api")
		outs, err := h.runFile(t, "8963_mutant_role_absent", "'devhealth_api'", "'card1_absent_role'")
		if err != nil {
			t.Fatalf("8963_mutant_role_absent: %v", err)
		}
		r, ok := outs["P2"]
		if !ok || len(r.rows) != 1 {
			t.Fatalf("8963_mutant_role_absent: P2 out %v, want one row", r.rows)
		}
		h.want(t, "8963_mutant_role_absent", r, 0, map[string]string{
			"role_found": "0", "tbl_insert": "false", "tbl_update": "false",
			"owned_insert_cols_held_of_15": "0", "owned_update_cols_held_of_10": "0", "verdict": "STOP-ROLE",
		})
	})
}
