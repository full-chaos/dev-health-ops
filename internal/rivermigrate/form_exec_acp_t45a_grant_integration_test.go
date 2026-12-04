//go:build integration

package rivermigrate_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate"
	"github.com/full-chaos/dev-health-ops/internal/rivermigrate"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE. Executes the read-only grant FORM FORM-T45A-GRANT-1 (CHAOS-14863): the FORM text byte for byte from its
// first line to its ROLLBACK, with three comment literals swapped to synthetic ones (the swap map below; sha256 below =
// the sha256 of the swapped text), statement by statement over the simple protocol as psql -v ON_ERROR_STOP=1 sends it,
// with statement_timeout 30000 as the FORM's PGOPTIONS. Its rows are printed in psql's -A -F"|" form (booleans t / f)
// and compared with the FORM's WANT lines. Three arms on one private server:
//
//	arm1: the chain to 0175 by dho's own upgrade, then the River hook (dho migrate river --apply-and-check) with the
//	      coordinator role named and the api role left to its default: WANT G0 0, S1 devhealth_api t,
//	      devhealth_coordinator t, public f.
//	arm2: the arm1 database after REVOKE EXECUTE on the function from both roles: WANT G0 0, S1 f / f / f.
//	arm3: the chain to 0172 only (no function), both roles present: WANT the G0 STOP cast error
//	      'STOP-G0 fn=0 roles=2' at G0, S1 never runs.
//
//go:embed testdata/form_t45a_grant_swapped.sql
var t45aGrantSQL string

const t45aGrantSHA256 = "b97eabe5058ddbc87fb483f8969bd07cef4c5490cf31a315f4018c62a6407d05"

var t45aGrantOrder = []string{"BEGIN", "G0", "S1", "ROLLBACK"}

// t45aGrantStatements splits the FORM at ";\n" (no statement or comment of it holds that text) and names each piece
// by its marker comment (-- G0 / -- S1) or its first SQL line (BEGIN / ROLLBACK). Each piece is sent with its comments.
func t45aGrantStatements(t *testing.T) map[string]string {
	t.Helper()
	marker := regexp.MustCompile(`^-- (G0|S1) `)
	var ids []string
	out := map[string]string{}
	for _, piece := range strings.Split(t45aGrantSQL, ";\n") {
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
	if got := strings.Join(ids, ","); got != strings.Join(t45aGrantOrder, ",") {
		t.Fatalf("statements = %s, want %s", got, strings.Join(t45aGrantOrder, ","))
	}
	return out
}

// t45aGrantRun runs the FORM on conn as psql -q -A -F"|" -v ON_ERROR_STOP=1 would: it returns the lines psql prints
// (per SELECT: the header, the rows, "(n row(s))"; an error as "ERROR:  <message>"), the id it stopped at and the error.
func t45aGrantRun(ctx context.Context, t *testing.T, conn *pgx.Conn, label string, stmts map[string]string) ([]string, string, error) {
	t.Helper()
	var lines []string
	for _, id := range t45aGrantOrder {
		rows, err := conn.Query(ctx, stmts[id], pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			_, _ = conn.Exec(ctx, "ROLLBACK", pgx.QueryExecModeSimpleProtocol)
			return t45aGrantError(t, label, id, lines, err)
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
				t.Fatalf("T45AGRANT %s %s values: %v", label, id, err)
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
			return t45aGrantError(t, label, id, lines, err)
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
		t.Logf("T45AGRANT %s out %d %s", label, index, line)
	}
	return lines, "", nil
}

func t45aGrantError(t *testing.T, label, id string, lines []string, err error) ([]string, string, error) {
	t.Helper()
	line := "ERROR:  " + err.Error()
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		line = "ERROR:  " + pgErr.Message
	}
	lines = append(lines, line)
	for index, out := range lines {
		t.Logf("T45AGRANT %s out %d %s", label, index, out)
	}
	t.Logf("T45AGRANT %s stopped at %s", label, id)
	return lines, id, err
}

func t45aGrantWantLines(t *testing.T, label string, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("T45AGRANT %s: psql lines\n%s\nwant\n%s", label, strings.Join(got, "\n"), strings.Join(want, "\n"))
		return
	}
	t.Logf("T45AGRANT %s: PASS (%d of %d lines as WANT)", label, len(got), len(want))
}

func TestFormExecAcpT45aGrantPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	sum := sha256.Sum256([]byte(t45aGrantSQL))
	if got := hex.EncodeToString(sum[:]); got != t45aGrantSHA256 {
		t.Fatalf("FORM text sha256 = %s, want %s", got, t45aGrantSHA256)
	}
	t.Logf("T45AGRANT form sha256 %s", t45aGrantSHA256)
	// The swap map's synthetic side, each once: the pod name, the database name and the ticket comment id of the
	// FORM's header comments. Nothing in a statement is swapped.
	for _, synthetic := range []string{"cell-postgresql-0", "database cell_db)", "comment 0c0c0c0c"} {
		if n := strings.Count(t45aGrantSQL, synthetic); n != 1 {
			t.Fatalf("the FORM text holds %q %d time(s), want 1", synthetic, n)
		}
	}
	// The FORM names the function the api and coordinator postures require (twice in to_regprocedure, once in
	// has_function_privilege) and the two role names this file creates (G0 twice, S1 once).
	if n := strings.Count(t45aGrantSQL, "'public."+postgresstore.MintSyncManualTriggerFunction+"'"); n != 3 {
		t.Fatalf("the FORM names 'public.%s' %d time(s), want 3", postgresstore.MintSyncManualTriggerFunction, n)
	}
	const (
		api, coordinator, domain, queue = "devhealth_api", "devhealth_coordinator", "devhealth_domain", "devhealth_queue"
		headDB, preDB                   = "cell_t45a_head", "cell_t45a_pre0173"
	)
	for _, role := range []string{api, coordinator} {
		if n := strings.Count(t45aGrantSQL, "'"+role+"'"); n != 3 {
			t.Fatalf("the FORM names '%s' %d time(s), want 3", role, n)
		}
	}
	stmts := t45aGrantStatements(t)

	baseline, err := pgmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := pgmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	head := pgmigrate.ChainThrough(chain, "0175")
	pre := pgmigrate.ChainThrough(chain, "0172")
	if len(head) != len(pre)+3 || head[len(pre)].Revision != "0173" || head[len(head)-1].Revision != "0175" ||
		pre[len(pre)-1].Revision != "0172" {
		t.Fatalf("the chain does not run 0172, 0173, 0174, 0175 (pre %d, head %d)", len(pre), len(head))
	}

	instance, err := containers.StartPostgresIsolated(ctx)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	admin, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	adminExec := func(statements ...string) {
		t.Helper()
		for _, statement := range statements {
			if _, err := admin.Exec(ctx, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	uriFor := func(database string) string {
		t.Helper()
		parsed, err := url.Parse(instance.URI)
		if err != nil {
			t.Fatal(err)
		}
		parsed.Path = "/" + database
		return parsed.String()
	}
	// connectTo opens a superuser session on database; form = true sets statement_timeout 30000 as the FORM's
	// PGOPTIONS does (the migration sessions keep the server default).
	connectTo := func(database string, form bool) *pgx.Conn {
		t.Helper()
		config, err := pgx.ParseConfig(uriFor(database))
		if err != nil {
			t.Fatal(err)
		}
		if form {
			config.RuntimeParams["statement_timeout"] = "30000"
		}
		conn, err := pgx.ConnectConfig(ctx, config)
		if err != nil {
			t.Fatalf("connect to %s: %v", database, err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}

	for _, role := range []string{api, coordinator, domain, queue} {
		adminExec("CREATE ROLE " + role + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'x'")
	}
	adminExec("CREATE DATABASE "+headDB, "CREATE DATABASE "+preDB)
	if _, err := pgmigrate.Upgrade(ctx, connectTo(headDB, false), baseline, head); err != nil {
		t.Fatalf("upgrade %s to 0175: %v", headDB, err)
	}
	if _, err := pgmigrate.Upgrade(ctx, connectTo(preDB, false), baseline, pre); err != nil {
		t.Fatalf("upgrade %s to 0172: %v", preDB, err)
	}

	// The River hook as the chart runs it: the coordinator role named, API_DATABASE_ROLE unset (default devhealth_api).
	settings := map[string]string{
		"MIGRATION_DATABASE_URI":          uriFor(headDB),
		"RIVER_DOMAIN_DATABASE_ROLE":      domain,
		"RIVER_QUEUE_DATABASE_ROLE":       queue,
		"RIVER_COORDINATOR_DATABASE_ROLE": coordinator,
		"AUTH_PROXY_SESSIONS":             "true",
		"AUTH_PLATFORM_ROLES_OWNED":       "true",
	}
	var stdout, stderr bytes.Buffer
	lookup := func(key string) (string, bool) { value, ok := settings[key]; return value, ok }
	if code := rivermigrate.Execute(ctx, "dho", []string{"--apply-and-check"}, lookup, &stdout, &stderr); code != cli.ExitOK {
		t.Fatalf("dho migrate river --apply-and-check on %s: exit %d\n%s%s", headDB, code, stdout.String(), stderr.String())
	}
	t.Logf("T45AGRANT river hook on %s: exit 0", headDB)

	function := "public." + postgresstore.MintSyncManualTriggerFunction
	held := func(conn *pgx.Conn, role string) bool {
		t.Helper()
		var ok bool
		if err := conn.QueryRow(ctx, "SELECT has_function_privilege($1, $2, 'EXECUTE')", role, function).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	headConn := connectTo(headDB, true)

	t.Run("arm1_grant_applied_want_t_t_f", func(t *testing.T) {
		lines, at, err := t45aGrantRun(ctx, t, headConn, "arm1", stmts)
		if err != nil {
			t.Fatalf("arm1: stopped at %s: %v", at, err)
		}
		t45aGrantWantLines(t, "arm1", lines, []string{
			"cost_gate_ok", "0", "(1 row)",
			"role_name|can_execute", "devhealth_api|t", "devhealth_coordinator|t", "public|f", "(3 rows)",
		})
	})

	t.Run("arm2_mutant_revoke_want_f_f_f", func(t *testing.T) {
		if _, err := headConn.Exec(ctx, "REVOKE EXECUTE ON FUNCTION "+function+" FROM "+api+", "+coordinator); err != nil {
			t.Fatalf("revoke: %v", err)
		}
		if held(headConn, api) || held(headConn, coordinator) {
			t.Fatal("arm2: a role still holds EXECUTE after the REVOKE; the mutant is not planted")
		}
		lines, at, err := t45aGrantRun(ctx, t, headConn, "arm2", stmts)
		if err != nil {
			t.Fatalf("arm2: stopped at %s: %v", at, err)
		}
		t45aGrantWantLines(t, "arm2", lines, []string{
			"cost_gate_ok", "0", "(1 row)",
			"role_name|can_execute", "devhealth_api|f", "devhealth_coordinator|f", "public|f", "(3 rows)",
		})
	})

	t.Run("arm3_pre0173_want_STOP-G0_fn0_roles2", func(t *testing.T) {
		preConn := connectTo(preDB, true)
		var exists bool
		if err := preConn.QueryRow(ctx, "SELECT to_regprocedure($1) IS NOT NULL", function).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if exists {
			t.Fatalf("arm3: %s exists at 0172", function)
		}
		lines, at, err := t45aGrantRun(ctx, t, preConn, "arm3", stmts)
		var pgErr *pgconn.PgError
		if err == nil || at != "G0" || !errors.As(err, &pgErr) || pgErr.Code != "22P02" {
			t.Fatalf("arm3: stopped at %q err %v, want the 22P02 STOP cast at G0", at, err)
		}
		t45aGrantWantLines(t, "arm3", lines, []string{`ERROR:  invalid input syntax for type integer: "STOP-G0 fn=0 roles=2"`})
	})
}
