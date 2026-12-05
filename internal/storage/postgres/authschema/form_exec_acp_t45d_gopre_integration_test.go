//go:build integration

package authschema

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE. Executes the read-only grant-option FORM FORM-T45D-GOPRE-2 (train45 step D pre-read): the FORM text byte
// for byte (testdata/form_t45d_gopre.sql; sha256 below = the sha256 of the FORM file; no literal is swapped, the FORM holds
// no prod host, pod or database name), statement by statement over the simple protocol as psql -v ON_ERROR_STOP=1 sends
// it, with statement_timeout 30000 as the FORM's PGOPTIONS. Its rows are printed in psql's -A -F"|" form (booleans t / f)
// and compared with the FORM's WANT lines. One private server (fixed role names: the FORM names the migrator
// devhealth_auth_migrator); the other three role names are synthetic:
//
//	arm1: the owner move to the migrator (it takes PublicPrivilegeSet WITH GRANT OPTION), then Apply as the migrator with
//	      the users-owned and SSO providers switches on (the auth migrations to the last one, 0058, and the grants pass):
//	      WANT G0 0, S1 the 7 rows t; the judge verdict "GOPRE: PASS (7 t)".
//	arm2: arm1's database after REVOKE GRANT OPTION FOR UPDATE (actor_id) ON public.billing_audit_log from the migrator:
//	      WANT G0 0, S1 that row f and the other 6 t; the judge verdict STOP naming that row.
//	arm3: public.refunds.initiated_by dropped: WANT the G0 STOP cast 'STOP-G0 role=1 tables=4 cols=3', S1 never runs.
//	arm4: public.billing_audit_log dropped too: WANT the G0 STOP cast 'STOP-G0 role=1 tables=3 cols=2'.
const (
	t45dGoprePath      = "testdata/form_t45d_gopre.sql"
	t45dGopreSHA256    = "0b8c01f36cfa3c7a8b7988c3aeafe3f78a78531aee649aa9ce3694da89a512b1"
	t45dGopreMigrator  = "devhealth_auth_migrator"
	t45dGopreHeader    = "table_name|privilege|column_name|grant_option"
	t45dGopreRevoked   = "billing_audit_log|UPDATE|actor_id"
	t45dGopreGatePlain = "cost_gate_ok"
)

var t45dGopreOrder = []string{"BEGIN", "G0", "S1", "ROLLBACK"}

// t45dGopreStatements splits the FORM at ";\n" (no statement or comment of it holds that text) and names each piece by
// its marker comment (-- G0 / -- S1) or its first SQL line (BEGIN / ROLLBACK). Each piece is sent with its comments.
func t45dGopreStatements(t *testing.T, form string) map[string]string {
	t.Helper()
	marker := regexp.MustCompile(`^-- (G0|S1) `)
	var ids []string
	out := map[string]string{}
	for _, piece := range strings.Split(form, ";\n") {
		statement := strings.TrimSpace(piece)
		if statement == "" {
			continue
		}
		id := ""
		for _, line := range strings.Split(statement, "\n") {
			if m := marker.FindStringSubmatch(line); m != nil {
				id = m[1]
				break
			}
			if strings.HasPrefix(line, "--") {
				continue
			}
			switch {
			case strings.HasPrefix(line, "BEGIN "):
				id = "BEGIN"
			case line == "ROLLBACK":
				id = "ROLLBACK"
			}
			break
		}
		if id == "" {
			t.Fatalf("a statement has no marker:\n%s", statement)
		}
		if _, seen := out[id]; seen {
			t.Fatalf("statement %s twice", id)
		}
		ids = append(ids, id)
		out[id] = statement
	}
	if got := strings.Join(ids, ","); got != strings.Join(t45dGopreOrder, ",") {
		t.Fatalf("statements = %s, want %s", got, strings.Join(t45dGopreOrder, ","))
	}
	return out
}

// t45dGopreRun runs the FORM on conn as psql -q -A -F"|" -v ON_ERROR_STOP=1 would: it returns the lines psql prints (per
// SELECT: the header, the rows, "(n row(s))"; an error as "ERROR:  <message>"), the id it stopped at and the error.
func t45dGopreRun(ctx context.Context, t *testing.T, conn *pgx.Conn, label string, stmts map[string]string) ([]string, string, error) {
	t.Helper()
	var lines []string
	for _, id := range t45dGopreOrder {
		rows, err := conn.Query(ctx, stmts[id], pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			_, _ = conn.Exec(ctx, "ROLLBACK", pgx.QueryExecModeSimpleProtocol)
			return t45dGopreError(t, label, id, lines, err)
		}
		var header []string
		for _, field := range rows.FieldDescriptions() {
			header = append(header, field.Name)
		}
		var body []string
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				rows.Close()
				t.Fatalf("T45DGOPRE %s %s values: %v", label, id, err)
			}
			cells := make([]string, len(values))
			for index, value := range values {
				switch v := value.(type) {
				case bool:
					cells[index] = map[bool]string{true: "t", false: "f"}[v]
				case nil:
					cells[index] = ""
				default:
					cells[index] = fmt.Sprint(v)
				}
			}
			body = append(body, strings.Join(cells, "|"))
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			_, _ = conn.Exec(ctx, "ROLLBACK", pgx.QueryExecModeSimpleProtocol)
			return t45dGopreError(t, label, id, lines, err)
		}
		if len(header) == 0 {
			continue // BEGIN / ROLLBACK: psql -q prints no command tag.
		}
		footer := fmt.Sprintf("(%d rows)", len(body))
		if len(body) == 1 {
			footer = "(1 row)"
		}
		lines = append(lines, strings.Join(header, "|"))
		lines = append(lines, body...)
		lines = append(lines, footer)
	}
	for index, line := range lines {
		t.Logf("T45DGOPRE %s out %d %s", label, index, line)
	}
	return lines, "", nil
}

func t45dGopreError(t *testing.T, label, id string, lines []string, err error) ([]string, string, error) {
	t.Helper()
	line := "ERROR:  " + err.Error()
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		line = "ERROR:  " + pgErr.Message
	}
	lines = append(lines, line)
	for index, out := range lines {
		t.Logf("T45DGOPRE %s out %d %s", label, index, out)
	}
	t.Logf("T45DGOPRE %s stopped at %s", label, id)
	return lines, id, err
}

// t45dGopreRows is the S1 row order of the FORM, derived from the code of this package: the table-level DELETE on
// userEraseTable, then per userEraseTables() table its UPDATE columns and its SELECT columns (userEraseColumns).
func t45dGopreRows() []string {
	rows := []string{userEraseTable + "|DELETE|-"}
	for _, table := range userEraseTables() {
		for _, privilege := range []string{"UPDATE", "SELECT"} {
			for _, column := range userEraseColumns(table, privilege) {
				rows = append(rows, table+"|"+privilege+"|"+column)
			}
		}
	}
	return rows
}

// t45dGopreWant is the psql out of the FORM when every row holds the grant option, except the rows in falseRows (f).
func t45dGopreWant(falseRows ...string) []string {
	lines := []string{t45dGopreGatePlain, "0", "(1 row)", t45dGopreHeader}
	rows := t45dGopreRows()
	for _, row := range rows {
		value := "t"
		if slices.Contains(falseRows, row) {
			value = "f"
		}
		lines = append(lines, row+"|"+value)
	}
	return append(lines, fmt.Sprintf("(%d rows)", len(rows)))
}

// t45dGopreVerdict is the last line gopre-judge-t45d-1.py prints for the same out (the setlocale line aside): PASS only
// on the exact 12 lines with 7 t rows; else STOP naming the f rows, the G0 STOP cast, or the shape.
func t45dGopreVerdict(lines []string) string {
	if slices.Equal(lines, t45dGopreWant()) {
		return "GOPRE: PASS (7 t)"
	}
	var falseRows []string
	for _, line := range lines {
		if strings.Count(line, "|") == 3 && strings.HasSuffix(line, "|f") {
			falseRows = append(falseRows, line)
		}
	}
	if len(falseRows) > 0 {
		return "GOPRE: STOP (" + strings.Join(falseRows, ", ") + ")"
	}
	gate := regexp.MustCompile(`STOP-G0 role=[0-9]+ tables=[0-9]+ cols=[0-9]+`)
	for _, line := range lines {
		if m := gate.FindString(line); m != "" {
			return "GOPRE: STOP (gate: " + m + ")"
		}
	}
	return fmt.Sprintf("GOPRE: STOP (shape: want %d lines, got %d)", len(t45dGopreWant()), len(lines))
}

func t45dGopreWantLines(t *testing.T, label string, got, want []string, verdict string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("T45DGOPRE %s: psql lines\n%s\nwant\n%s", label, strings.Join(got, "\n"), strings.Join(want, "\n"))
		return
	}
	if v := t45dGopreVerdict(got); v != verdict {
		t.Errorf("T45DGOPRE %s: verdict %q, want %q", label, v, verdict)
		return
	}
	t.Logf("T45DGOPRE %s: lines as WANT (%d), verdict %s", label, len(got), verdict)
}

func TestFormExecAcpT45dGoprePostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	data, err := os.ReadFile(t45dGoprePath)
	if err != nil {
		t.Fatal(err)
	}
	form := string(data)
	sum := sha256.Sum256(data)
	if got := hex.EncodeToString(sum[:]); got != t45dGopreSHA256 {
		t.Fatalf("FORM text sha256 = %s, want %s", got, t45dGopreSHA256)
	}
	t.Logf("T45DGOPRE form sha256 %s", t45dGopreSHA256)
	// The FORM names the migrator 4 times (G0 once, S1 gate once, has_table_privilege and has_column_privilege).
	if n := strings.Count(form, "'"+t45dGopreMigrator+"'"); n != 4 {
		t.Fatalf("the FORM names '%s' %d time(s), want 4", t45dGopreMigrator, n)
	}
	// The FORM's WANT rows are the erase rows of this package, in its order, and each is in the set the grants pass
	// precheck reads with the switches of the step (users owned, SSO providers owned, org writes off).
	rows := t45dGopreRows()
	if len(rows) != 7 {
		t.Fatalf("the erase declares %d grant-option rows, want 7: %v", len(rows), rows)
	}
	for index, row := range rows {
		parts := strings.Split(row, "|")
		var tuple string
		if parts[2] == "-" {
			tuple = fmt.Sprintf("(%d, '%s', '%s', NULL)", index+1, parts[0], parts[1])
		} else {
			tuple = fmt.Sprintf("(%d, '%s', '%s', '%s')", index+1, parts[0], parts[1], parts[2])
		}
		if !strings.Contains(form, tuple) {
			t.Fatalf("the FORM has no S1 row %s for %s", tuple, row)
		}
		if !strings.Contains(form, row) {
			t.Fatalf("the FORM's WANT comment does not name %s", row)
		}
		held := false
		for _, entry := range publicPrivilegeSetFor(true, true, false) {
			if entry.Table != parts[0] || entry.Privilege != parts[1] {
				continue
			}
			if (parts[2] == "-" && entry.Columns == nil) || slices.Contains(entry.Columns, parts[2]) {
				held = true
			}
		}
		if !held {
			t.Fatalf("%s is not in publicPrivilegeSetFor(users owned, SSO providers owned)", row)
		}
	}
	stmts := t45dGopreStatements(t, form)

	instance, err := containers.StartPostgresIsolated(ctx)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if err := instance.Close(closeCtx); err != nil {
			t.Errorf("terminate PostgreSQL: %v", err)
		}
	})
	env := newOwnerMoveEnvNamed(t, ctx, false, instance, []string{"cell_t45d_owner", t45dGopreMigrator, "cell_t45d_auth", "cell_t45d_writer"})
	if env.migratorRole != t45dGopreMigrator {
		t.Fatalf("the migrator role is %q, want %q", env.migratorRole, t45dGopreMigrator)
	}
	env.move(t, ctx, env.moveOptions(true))
	options := env.options(true)
	options.SSOProvidersOwned = true
	if _, err := Apply(ctx, env.migrator, options); err != nil {
		t.Fatalf("Apply as the migrator with users owned and SSO providers owned: %v", err)
	}
	var version int
	if err := env.admin.QueryRow(ctx, `SELECT max(version) FROM auth.schema_migrations`).Scan(&version); err != nil {
		t.Fatalf("read the auth schema version: %v", err)
	}
	// CI tests the merge ref (ops main + this branch), whose auth lineage may run past 0058: at origin/main 1bcda3fdfac,
	// 0059_organization_tier_intent_seq.sql:7 (ALTER TABLE organizations ADD COLUMN tier_intent_seq) and
	// 0060_sso_domain_proofs.sql:13-34 (CREATE TABLE sso_domain_proofs and its two audit_commit_guard triggers), both in
	// the auth schema. Apply takes no target version, so the leg applies the lineage head and holds that no migration
	// past 0058 names a table of the 7 rows or grants or revokes anything.
	if version < 58 || version != env.lastVersion {
		t.Fatalf("the auth schema is at %d (last embedded %d), want the lineage head, at least 58 (0058_principal_user_delete_guard)", version, env.lastVersion)
	}
	migrations, err := Migrations()
	if err != nil {
		t.Fatal(err)
	}
	touches := regexp.MustCompile(`(?i)\b(users|billing_audit_log|impersonation_sessions|refunds|grant|revoke)\b`)
	for _, m := range migrations {
		if m.Version <= 58 {
			continue
		}
		if hit := touches.FindString(m.SQL); hit != "" {
			t.Fatalf("auth migration %04d_%s names %q: it may change the 7 grant-option rows; read it before this leg passes", m.Version, m.Name, hit)
		}
		t.Logf("T45DGOPRE auth migration %04d_%s (past 0058) names no table of the 7 rows and no GRANT / REVOKE", m.Version, m.Name)
	}
	t.Logf("T45DGOPRE auth schema version %d, users owned + SSO providers owned grants applied", version)

	config, err := pgx.ParseConfig(instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	config.RuntimeParams["statement_timeout"] = "30000"
	formConn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatalf("connect for the FORM: %v", err)
	}
	t.Cleanup(func() { _ = formConn.Close(context.Background()) })
	optionHeld := func(t *testing.T, table, privilege, column string) bool {
		t.Helper()
		var held bool
		if err := env.admin.QueryRow(ctx, `SELECT has_column_privilege($1, 'public.'||$2, $3, $4)`, t45dGopreMigrator, table, column,
			privilege+" WITH GRANT OPTION").Scan(&held); err != nil {
			t.Fatal(err)
		}
		return held
	}

	t.Run("arm1_grant_options_held_want_7_t_PASS", func(t *testing.T) {
		lines, at, err := t45dGopreRun(ctx, t, formConn, "arm1", stmts)
		if err != nil {
			t.Fatalf("arm1: stopped at %s: %v", at, err)
		}
		t45dGopreWantLines(t, "arm1", lines, t45dGopreWant(), "GOPRE: PASS (7 t)")
	})

	t.Run("arm2_one_option_revoked_want_that_row_f_STOP", func(t *testing.T) {
		if _, err := env.old.Exec(ctx, `REVOKE GRANT OPTION FOR UPDATE (actor_id) ON TABLE public.billing_audit_log FROM `+
			Quote(mustValidatedIdentifier(t45dGopreMigrator))+` CASCADE`); err != nil {
			t.Fatalf("revoke: %v", err)
		}
		if optionHeld(t, "billing_audit_log", "UPDATE", "actor_id") {
			t.Fatal("arm2: the migrator still holds UPDATE (actor_id) WITH GRANT OPTION; the mutant is not planted")
		}
		if !optionHeld(t, "billing_audit_log", "SELECT", "actor_id") {
			t.Fatal("arm2: the revoke took SELECT (actor_id) WITH GRANT OPTION too; the mutant is not one row")
		}
		lines, at, err := t45dGopreRun(ctx, t, formConn, "arm2", stmts)
		if err != nil {
			t.Fatalf("arm2: stopped at %s: %v", at, err)
		}
		t45dGopreWantLines(t, "arm2", lines, t45dGopreWant(t45dGopreRevoked), "GOPRE: STOP ("+t45dGopreRevoked+"|f)")
	})

	t.Run("arm3_column_missing_want_STOP-G0_role1_tables4_cols3", func(t *testing.T) {
		if _, err := env.old.Exec(ctx, `ALTER TABLE public.refunds DROP COLUMN initiated_by CASCADE`); err != nil {
			t.Fatalf("drop the column: %v", err)
		}
		lines, at, err := t45dGopreRun(ctx, t, formConn, "arm3", stmts)
		var pgErr *pgconn.PgError
		if err == nil || at != "G0" || !errors.As(err, &pgErr) || pgErr.Code != "22P02" {
			t.Fatalf("arm3: stopped at %q err %v, want the 22P02 STOP cast at G0", at, err)
		}
		t45dGopreWantLines(t, "arm3", lines, []string{`ERROR:  invalid input syntax for type integer: "STOP-G0 role=1 tables=4 cols=3"`},
			"GOPRE: STOP (gate: STOP-G0 role=1 tables=4 cols=3)")
	})

	t.Run("arm4_table_missing_want_STOP-G0_role1_tables3_cols2", func(t *testing.T) {
		if _, err := env.old.Exec(ctx, `DROP TABLE public.billing_audit_log CASCADE`); err != nil {
			t.Fatalf("drop the table: %v", err)
		}
		lines, at, err := t45dGopreRun(ctx, t, formConn, "arm4", stmts)
		var pgErr *pgconn.PgError
		if err == nil || at != "G0" || !errors.As(err, &pgErr) || pgErr.Code != "22P02" {
			t.Fatalf("arm4: stopped at %q err %v, want the 22P02 STOP cast at G0", at, err)
		}
		t45dGopreWantLines(t, "arm4", lines, []string{`ERROR:  invalid input syntax for type integer: "STOP-G0 role=1 tables=3 cols=2"`},
			"GOPRE: STOP (gate: STOP-G0 role=1 tables=3 cols=2)")
	})
}
