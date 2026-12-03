//go:build integration

package oidc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

const form7819SHA256 = "96a78a69c5bb08e6e4d083e40f7ff912f914fc3b9f870535370ce8fc1cba8f4e"

// form7819SQL is FORM-7819-5.sql byte for byte; TestForm7819FormTextIsPinned pins it by sha256.
const form7819SQL = `-- FORM-7819-5: counts of OIDC SSO provider rows whose stored endpoint is not an https URL (CHAOS-7819).
-- Read only. Counts only: no org id, no provider id, no URL, no row text. Table-wide on purpose (the question is "any row"),
-- so no organization filter is applied; the output holds integers and static labels only.
-- Table: public.sso_providers (baseline head: config json NOT NULL, protocol text, status text). The OIDC endpoints live in
-- config as token_endpoint, userinfo_endpoint, jwks_uri, authorization_endpoint (internal/auth/identity/oidc/provider.go:131-144).
-- Writers: go-api admin route (internal/auth/authapi/provisioning_sso*.go); no other writer in this repository.
-- Rule mirrored (internal/auth/identity/oidc/endpoint_https.go requireHTTPSEndpoint): https + host + no userinfo; plain http is
-- refused on every host (no loopback form). The regex approximates url.Parse: an exotic value can differ from the Go rule by
-- one row; a count > 0 stops the roll for an owner decision.
-- Effective authorization endpoint = stored authorization_endpoint, else issuer || '/authorize' (service.go authorize).
-- The stored token, userinfo and jwks endpoints are used ONLY when both token_endpoint and jwks_uri are stored
-- (internal/auth/identity/oidc/discovery.go resolveMetadata); so those three kinds are counted only on such rows. Every other
-- oidc row resolves through the live discovery document, not visible here: counted as rows_via_discovery (INFO only).
-- The authorization endpoint is counted on every oidc row with valid json.
-- json column guard: config is json, not jsonb. pg_input_is_valid(config::text, 'jsonb') is checked before any cast, so a
-- stored NUL escape or a bad surrogate never reaches a ->> operator and no CONTEXT line can print stored text. Such rows
-- count as bad_json.
-- Run: psql -X -A -F'|' -v ON_ERROR_STOP=1 -f FORM-7819-5.sql (PG16+ for pg_input_is_valid; baseline dump is PG 18.4). No SET.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

-- stmt0 G0 catalog gate (reads no data). WANT cost_gate_ok = 0: one table found, heap + TOAST bytes <= 268435456.
SELECT CASE WHEN g.tables_found = 1 AND g.bytes <= 268435456 THEN 0
            ELSE ('STOP-G0 tables=' || g.tables_found || ' bytes=' || COALESCE(g.bytes, -1))::int
       END AS cost_gate_ok
FROM (
  SELECT count(*) AS tables_found,
         max(pg_relation_size(c.oid) + CASE WHEN c.reltoastrelid = 0 THEN 0 ELSE pg_relation_size(c.reltoastrelid) END) AS bytes
  FROM pg_catalog.pg_class AS c
  JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
  WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname = 'sso_providers'
) AS g;

-- stmt1 G1 row gate: at most 100000 rows, counted under a LIMIT so the scan is capped. WANT cost_gate_ok = 0.
-- The STOP text reads the count: a constant cast in an unused CASE branch is folded at plan time and would always raise.
SELECT CASE WHEN c.n <= 100000 THEN 0
            ELSE ('STOP-G1 rows=' || c.n)::int
       END AS cost_gate_ok
FROM (SELECT count(*) AS n FROM (SELECT 1 FROM public.sso_providers LIMIT 100001) AS capped) AS c;

-- stmt2 counts. Work: ONE scan of sso_providers (<= 100000 rows, <= 256 MiB by stmt0); every CTE is MATERIALIZED, so later
-- references read the materialized result, not the table. WANT want_ok = 1 (a failed consistency check casts a STOP text).
WITH oidc AS MATERIALIZED (
  SELECT row_number() OVER () AS rn, s.status,
         CASE WHEN pg_input_is_valid(s.config::text, 'jsonb') THEN s.config::jsonb END AS cj
  FROM public.sso_providers AS s
  WHERE s.protocol = 'oidc'
  LIMIT 100001
), fields AS MATERIALIZED (
  SELECT o.rn, o.status, o.cj IS NULL AS bad_json,
         (jsonb_typeof(o.cj -> 'token_endpoint') = 'string' AND o.cj ->> 'token_endpoint' <> ''
          AND jsonb_typeof(o.cj -> 'jwks_uri') = 'string' AND o.cj ->> 'jwks_uri' <> '') AS stored,
         CASE WHEN jsonb_typeof(o.cj -> 'token_endpoint') = 'string' AND o.cj ->> 'token_endpoint' <> '' THEN o.cj ->> 'token_endpoint' END AS tok,
         CASE WHEN jsonb_typeof(o.cj -> 'userinfo_endpoint') = 'string' AND o.cj ->> 'userinfo_endpoint' <> '' THEN o.cj ->> 'userinfo_endpoint' END AS uinfo,
         CASE WHEN jsonb_typeof(o.cj -> 'jwks_uri') = 'string' AND o.cj ->> 'jwks_uri' <> '' THEN o.cj ->> 'jwks_uri' END AS jwks,
         CASE WHEN jsonb_typeof(o.cj -> 'authorization_endpoint') = 'string' AND o.cj ->> 'authorization_endpoint' <> '' THEN o.cj ->> 'authorization_endpoint'
              WHEN o.cj IS NOT NULL THEN CASE WHEN jsonb_typeof(o.cj -> 'issuer') = 'string' THEN o.cj ->> 'issuer' ELSE '' END || '/authorize'
         END AS authz
  FROM oidc AS o
), kinds AS MATERIALIZED (
  SELECT f.rn, f.status, k.kind,
         NOT (k.val ~* '^https://[^/?#@[:space:]\\:][^/?#@[:space:]\\]*([/?#]|$)') AS non_https
  FROM fields AS f
  CROSS JOIN LATERAL (VALUES ('token', CASE WHEN f.stored THEN f.tok END), ('userinfo', CASE WHEN f.stored THEN f.uinfo END),
                            ('jwks', CASE WHEN f.stored THEN f.jwks END), ('authorization', f.authz)) AS k(kind, val)
  WHERE k.val IS NOT NULL
), totals AS (
  SELECT count(*) AS oidc_rows,
         count(*) FILTER (WHERE bad_json) AS bad_json,
         count(*) FILTER (WHERE NOT bad_json AND (tok IS NULL OR jwks IS NULL)) AS rows_via_discovery
  FROM fields
), per_kind AS (
  SELECT count(*) FILTER (WHERE kind = 'token') AS token_with_value,
         count(*) FILTER (WHERE kind = 'token' AND non_https) AS token_non_https,
         count(*) FILTER (WHERE kind = 'userinfo') AS userinfo_with_value,
         count(*) FILTER (WHERE kind = 'userinfo' AND non_https) AS userinfo_non_https,
         count(*) FILTER (WHERE kind = 'jwks') AS jwks_with_value,
         count(*) FILTER (WHERE kind = 'jwks' AND non_https) AS jwks_non_https,
         count(*) FILTER (WHERE kind = 'authorization') AS authorization_with_value,
         count(*) FILTER (WHERE kind = 'authorization' AND non_https) AS authorization_non_https
  FROM kinds
), rows_bad AS (
  SELECT count(DISTINCT rn) AS rows_non_https_any,
         count(DISTINCT rn) FILTER (WHERE status = 'active') AS rows_non_https_any_active
  FROM kinds
  WHERE non_https
)
SELECT t.oidc_rows, t.bad_json, t.rows_via_discovery,
       p.token_with_value, p.token_non_https, p.userinfo_with_value, p.userinfo_non_https,
       p.jwks_with_value, p.jwks_non_https, p.authorization_with_value, p.authorization_non_https,
       r.rows_non_https_any, r.rows_non_https_any_active,
       CASE WHEN t.bad_json <= t.oidc_rows AND t.rows_via_discovery <= t.oidc_rows
                 AND p.token_non_https <= p.token_with_value AND p.userinfo_non_https <= p.userinfo_with_value
                 AND p.jwks_non_https <= p.jwks_with_value AND p.authorization_non_https <= p.authorization_with_value
                 AND r.rows_non_https_any <= t.oidc_rows AND r.rows_non_https_any_active <= r.rows_non_https_any
            THEN 1 ELSE ('STOP-S2 want oidc_rows=' || t.oidc_rows)::int
       END AS want_ok
FROM totals AS t CROSS JOIN per_kind AS p CROSS JOIN rows_bad AS r;

ROLLBACK;
`

type formRun struct {
	rows    []map[string]string
	printed string
	err     error
}

// form7819DB is a private database with the migrated schema and the given provider rows.
func form7819DB(ctx context.Context, t *testing.T, seeds []formSeed) (string, *pgxpool.Pool, uuid.UUID) {
	t.Helper()
	instance := pgschema.Start(ctx, t)
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	org := uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO public.organizations (id, slug, name, tier) VALUES ($1, $2, $3, 'enterprise')`,
		org, "org-"+org.String(), "Org "+org.String()); err != nil {
		t.Fatalf("seed org: %v", err)
	}
	form7819Seed(ctx, t, pool, org, seeds)
	return instance.URI, pool, org
}

func form7819Seed(ctx context.Context, t *testing.T, pool *pgxpool.Pool, org uuid.UUID, seeds []formSeed) {
	t.Helper()
	for _, seed := range seeds {
		id := uuid.New()
		if _, err := pool.Exec(ctx, `INSERT INTO public.sso_providers (id, org_id, name, protocol, status, config) VALUES ($1, $2, $3, $4, $5, $6::json)`,
			id, org, "provider "+id.String(), seed.protocol, seed.status, seed.config); err != nil {
			t.Fatalf("seed provider: %v", err)
		}
	}
}

// runForm7819 sends sql as one simple-protocol batch on its own connection and keeps everything that would print:
// column names, values, and every field of an error.
func runForm7819(ctx context.Context, t *testing.T, uri, sql string) formRun {
	t.Helper()
	conn, err := pgx.Connect(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var run formRun
	var printed strings.Builder
	results := conn.PgConn().Exec(ctx, sql)
	for results.NextResult() {
		reader := results.ResultReader()
		var names []string
		for _, field := range reader.FieldDescriptions() {
			names = append(names, field.Name)
		}
		for reader.NextRow() {
			row := map[string]string{}
			for i, value := range reader.Values() {
				row[names[i]] = string(value)
				printed.WriteString(names[i] + "=" + string(value) + "|")
			}
			run.rows = append(run.rows, row)
		}
		if _, err := reader.Close(); err != nil {
			run.err = err
		}
	}
	if err := results.Close(); err != nil {
		run.err = err
	}
	if run.err != nil {
		printed.WriteString(run.err.Error())
		var pgErr *pgconn.PgError
		if errors.As(run.err, &pgErr) {
			for _, text := range []string{pgErr.Message, pgErr.Detail, pgErr.Hint, pgErr.Where, pgErr.InternalQuery, pgErr.Code} {
				printed.WriteString("|" + text)
			}
		}
	}
	run.printed = printed.String()
	return run
}

func form7819NoStoredText(t *testing.T, printed string) {
	t.Helper()
	for _, word := range []string{"example", "synthetic", "://", "@", "nul."} {
		if strings.Contains(printed, word) {
			t.Fatalf("the FORM printed %q: %q", word, printed)
		}
	}
}

func form7819Replace(t *testing.T, sql, old, replacement string) string {
	t.Helper()
	if !strings.Contains(sql, old) {
		t.Fatalf("the FORM text lacks %q", old)
	}
	return strings.ReplaceAll(sql, old, replacement)
}

func TestForm7819FormTextIsPinned(t *testing.T) {
	sum := sha256.Sum256([]byte(form7819SQL))
	if got := hex.EncodeToString(sum[:]); got != form7819SHA256 {
		t.Fatalf("FORM text sha256 %s, want %s", got, form7819SHA256)
	}
	if regexp.MustCompile(`(?im)^\s*(SET|COMMIT|EXPLAIN)\b`).MatchString(form7819SQL) {
		t.Fatal("the FORM holds a SET, COMMIT or EXPLAIN statement")
	}
	if !strings.HasPrefix(form7819SQL[strings.Index(form7819SQL, "BEGIN"):], "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;") ||
		!strings.HasSuffix(form7819SQL, "ROLLBACK;\n") {
		t.Fatal("the FORM does not run in a read-only transaction that ends with ROLLBACK")
	}
}

// The FORM's counts equal the counts the Go rule gives over the same seeded values, and it prints no stored text.
func TestForm7819CountsEqualTheGoRule(t *testing.T) {
	ctx := context.Background()
	uri, _, _ := form7819DB(ctx, t, form7819Seeds())
	run := runForm7819(ctx, t, uri, form7819SQL)
	if run.err != nil {
		t.Fatalf("the FORM failed: %v", run.err)
	}
	if len(run.rows) != 3 {
		t.Fatalf("the FORM printed %d data rows, want 3 (G0, G1, counts)", len(run.rows))
	}
	for i := 0; i < 2; i++ {
		if run.rows[i]["cost_gate_ok"] != "0" {
			t.Fatalf("gate %d printed %v, want cost_gate_ok 0", i, run.rows[i])
		}
	}
	counts := run.rows[2]
	if counts["want_ok"] != "1" {
		t.Fatalf("want_ok %q, want 1", counts["want_ok"])
	}
	want := form7819Expected(form7819Seeds())
	for _, column := range []string{"oidc_rows", "bad_json", "rows_via_discovery",
		"token_with_value", "token_non_https", "userinfo_with_value", "userinfo_non_https",
		"jwks_with_value", "jwks_non_https", "authorization_with_value", "authorization_non_https",
		"rows_non_https_any", "rows_non_https_any_active"} {
		if counts[column] != strconv.Itoa(want[column]) {
			t.Errorf("%s: FORM %q, Go rule %d", column, counts[column], want[column])
		}
	}
	form7819NoStoredText(t, run.printed)
}

// A gate that fires stops before any count is read.
func TestForm7819GateArmsStopBeforeAnyCount(t *testing.T) {
	ctx := context.Background()
	uri, _, _ := form7819DB(ctx, t, form7819Seeds())
	arms := [][4]string{
		{"G0", "STOP-G0", "268435456", "0"},
		{"G1", "STOP-G1", "c.n <= 100000 THEN 0", "c.n <= 0 THEN 0"},
	}
	rowsBeforeTheStop := []int{0, 1}
	for i, arm := range arms {
		t.Run(arm[0], func(t *testing.T) {
			run := runForm7819(ctx, t, uri, form7819Replace(t, form7819SQL, arm[2], arm[3]))
			if run.err == nil || !strings.Contains(run.err.Error(), arm[1]) {
				t.Fatalf("error %v, want %s", run.err, arm[1])
			}
			if len(run.rows) != rowsBeforeTheStop[i] {
				t.Fatalf("%d data rows before the stop, want %d", len(run.rows), rowsBeforeTheStop[i])
			}
			for _, row := range run.rows {
				if _, counted := row["oidc_rows"]; counted {
					t.Fatalf("a count was printed after the gate fired: %v", row)
				}
			}
			form7819NoStoredText(t, run.printed)
		})
	}
}

// Mutants: the NUL guard is what keeps the stored text out of an error, and the comparison notices a changed rule.
func TestForm7819MutantsAreCaught(t *testing.T) {
	ctx := context.Background()
	uri, _, _ := form7819DB(ctx, t, form7819Seeds())
	t.Run("without the json guard the NUL row raises 22P05", func(t *testing.T) {
		run := runForm7819(ctx, t, uri, form7819Replace(t, form7819SQL, "pg_input_is_valid(s.config::text, 'jsonb')", "true"))
		var pgErr *pgconn.PgError
		if !errors.As(run.err, &pgErr) || pgErr.Code != "22P05" {
			t.Fatalf("error %v, want SQLSTATE 22P05", run.err)
		}
	})
	t.Run("a rule that accepts http changes the counts", func(t *testing.T) {
		run := runForm7819(ctx, t, uri, form7819Replace(t, form7819SQL, "'^https://[", "'^https?://["))
		if run.err != nil || len(run.rows) != 3 {
			t.Fatalf("mutant run: %v, %d rows", run.err, len(run.rows))
		}
		want := form7819Expected(form7819Seeds())
		if run.rows[2]["token_non_https"] == strconv.Itoa(want["token_non_https"]) {
			t.Fatalf("the mutant kept token_non_https %s: the comparison would not notice a rule change", run.rows[2]["token_non_https"])
		}
	})
}

// INFO: where the SQL rule and url.Parse disagree. A disagreement is printed as a named line and never fails the cell.
func TestForm7819InfoGapBetweenURLParseAndTheSQLRule(t *testing.T) {
	ctx := context.Background()
	uri, pool, org := form7819DB(ctx, t, nil)
	cases := [][2]string{
		{"percent-escape-host", "https://%zz/token"},
		{"non-numeric-port", "https://idp.example:abc/token"},
		{"space-in-host", "https://id p.example/token"},
	}
	for _, c := range cases {
		if _, err := pool.Exec(ctx, `DELETE FROM public.sso_providers`); err != nil {
			t.Fatal(err)
		}
		config := fmt.Sprintf(`{"issuer":"https://idp.example","token_endpoint":%q,"jwks_uri":"https://idp.example/jwks"}`, c[1])
		form7819Seed(ctx, t, pool, org, []formSeed{{"oidc", "active", config}})
		run := runForm7819(ctx, t, uri, form7819SQL)
		if run.err != nil || len(run.rows) != 3 {
			t.Fatalf("the FORM failed on %s: %v, %d rows", c[0], run.err, len(run.rows))
		}
		goRefuses := requireHTTPSEndpoint("token", c[1]) != nil
		sqlRefuses := run.rows[2]["token_non_https"] == "1"
		if goRefuses == sqlRefuses {
			t.Logf("INFO FORM7819-GAP name=%s agree go_refuses=%v", c[0], goRefuses)
			continue
		}
		t.Logf("INFO FORM7819-GAP name=%s go_refuses=%v sql_refuses=%v", c[0], goRefuses, sqlRefuses)
	}
}
