//go:build integration

package pgmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/url"
	"strconv"
	"strings"
	"testing"

	tcexec "github.com/testcontainers/testcontainers-go/exec"

	"github.com/full-chaos/dev-health-ops/internal/pgmigrate"
)

// card13532SQL is CARD-13532-owner-read-2.sql byte for byte; the pass cell logs its sha256.
const card13532SQL = `-- CARD-13532-owner-read-2 (fcc lane-13532c, CHAOS-13532). Read only: the checks of the 0168 guard
-- (internal/pgmigrate/sql/0168_drop_internal_service_credentials.sql at ops 1504ffab399e) without the LOCK, the
-- FK drops and the DROP. One transaction, REPEATABLE READ READ ONLY, ends ROLLBACK. No SET. Each statement has its
-- own cost gate (STOP-G<n>, a named cast error before any data row). Output: catalog names and counts only.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- stmt G0: the size gate alone. WANT G0|cost_gate_ok=0
SELECT 'G0|cost_gate_ok=' || (SELECT CASE WHEN z.ok THEN 0 ELSE ('STOP-G0 ' || z.why)::int END
       FROM (SELECT t.bytes IS NOT NULL AND t.bytes <= 8388608 /*G0-T-CAP*/ AND k.bytes <= 268435456 /*G0-C-CAP*/
                    AND to_regclass('public.internal_service_credential_audits') IS NOT NULL
                    AND to_regclass('public.worker_operator_audits') IS NOT NULL
                    AND to_regclass('public.alembic_version') IS NOT NULL AS ok,
                    'target_bytes=' || coalesce(t.bytes::text, 'absent') || ' catalog_bytes=' || coalesce(k.bytes::text, 'null')
                    || ' audit_tables=' || (to_regclass('public.internal_service_credential_audits') IS NOT NULL)::text
                    || ',' || (to_regclass('public.worker_operator_audits') IS NOT NULL)::text
                    || ' alembic_version=' || (to_regclass('public.alembic_version') IS NOT NULL)::text AS why
             FROM (SELECT (SELECT pg_catalog.pg_relation_size(r.oid)
                                  + CASE WHEN r.reltoastrelid = 0 THEN 0 ELSE pg_catalog.pg_relation_size(r.reltoastrelid) END
                           FROM pg_catalog.pg_class AS r
                           WHERE r.oid = to_regclass('public.internal_service_credentials')) AS bytes) AS t,
                  (SELECT sum(pg_catalog.pg_relation_size(c.oid))::bigint AS bytes
                   FROM pg_catalog.pg_class AS c
                   WHERE c.oid IN ('pg_catalog.pg_class'::regclass, 'pg_catalog.pg_constraint'::regclass,
                                   'pg_catalog.pg_depend'::regclass, 'pg_catalog.pg_attribute'::regclass,
                                   'pg_catalog.pg_index'::regclass, 'pg_catalog.pg_type'::regclass,
                                   'pg_catalog.pg_trigger'::regclass, 'pg_catalog.pg_namespace'::regclass)
                      OR c.oid = to_regclass('public.alembic_version')) AS k) AS z) AS line;
-- stmt S1: the session login (= the ops migrate login: deploy scripts/load-secrets.sh builds MIGRATION_DATABASE_URI from
-- the same chart postgresql.credentials user as POSTGRES_USER), the owner of each of the three tables (0168 locks all
-- three, ALTERs both audit tables and DROPs the target: each needs the owner role) and whether the login is a member
-- of that owner role (pg_has_role MEMBER: true for the owner itself and for a superuser), and the recorded revisions.
SELECT x.line
FROM (
    SELECT 'S1|login=' || session_user
           || '|owner=' || pg_catalog.pg_get_userbyid(c.relowner)
           || '|member=' || CASE WHEN pg_catalog.pg_has_role(session_user, c.relowner, 'MEMBER') THEN 't' ELSE 'f' END
           || '|owner_credential_audits=' || coalesce((SELECT pg_catalog.pg_get_userbyid(a.relowner) || '|member_credential_audits='
                                                              || CASE WHEN pg_catalog.pg_has_role(session_user, a.relowner, 'MEMBER') THEN 't' ELSE 'f' END
                                                       FROM pg_catalog.pg_class AS a
                                                       WHERE a.oid = to_regclass('public.internal_service_credential_audits')), 'absent')
           || '|owner_operator_audits=' || coalesce((SELECT pg_catalog.pg_get_userbyid(w.relowner) || '|member_operator_audits='
                                                            || CASE WHEN pg_catalog.pg_has_role(session_user, w.relowner, 'MEMBER') THEN 't' ELSE 'f' END
                                                     FROM pg_catalog.pg_class AS w
                                                     WHERE w.oid = to_regclass('public.worker_operator_audits')), 'absent')
           || '|revisions=' || coalesce((SELECT string_agg(v.version_num, ',' ORDER BY v.version_num) FROM public.alembic_version AS v), 'none') AS line
    FROM pg_catalog.pg_class AS c
    WHERE c.oid = to_regclass('public.internal_service_credentials')
) AS x
WHERE (SELECT CASE WHEN z.ok THEN 0 ELSE ('STOP-G1 ' || z.why)::int END
       FROM (SELECT t.bytes IS NOT NULL AND t.bytes <= 8388608 /*G1-T-CAP*/ AND k.bytes <= 268435456 /*G1-C-CAP*/
                    AND to_regclass('public.internal_service_credential_audits') IS NOT NULL
                    AND to_regclass('public.worker_operator_audits') IS NOT NULL
                    AND to_regclass('public.alembic_version') IS NOT NULL AS ok,
                    'target_bytes=' || coalesce(t.bytes::text, 'absent') || ' catalog_bytes=' || coalesce(k.bytes::text, 'null')
                    || ' audit_tables=' || (to_regclass('public.internal_service_credential_audits') IS NOT NULL)::text
                    || ',' || (to_regclass('public.worker_operator_audits') IS NOT NULL)::text
                    || ' alembic_version=' || (to_regclass('public.alembic_version') IS NOT NULL)::text AS why
             FROM (SELECT (SELECT pg_catalog.pg_relation_size(r.oid)
                                  + CASE WHEN r.reltoastrelid = 0 THEN 0 ELSE pg_catalog.pg_relation_size(r.reltoastrelid) END
                           FROM pg_catalog.pg_class AS r
                           WHERE r.oid = to_regclass('public.internal_service_credentials')) AS bytes) AS t,
                  (SELECT sum(pg_catalog.pg_relation_size(c.oid))::bigint AS bytes
                   FROM pg_catalog.pg_class AS c
                   WHERE c.oid IN ('pg_catalog.pg_class'::regclass, 'pg_catalog.pg_constraint'::regclass,
                                   'pg_catalog.pg_depend'::regclass, 'pg_catalog.pg_attribute'::regclass,
                                   'pg_catalog.pg_index'::regclass, 'pg_catalog.pg_type'::regclass,
                                   'pg_catalog.pg_trigger'::regclass, 'pg_catalog.pg_namespace'::regclass)
                      OR c.oid = to_regclass('public.alembic_version')) AS k) AS z) = 0;
-- stmt S2: inbound foreign keys, found as 0168 finds them (columns, never names).
WITH ids AS (
        SELECT to_regclass('public.internal_service_credentials')::oid AS target,
               to_regclass('public.internal_service_credential_audits')::oid AS credential_audits,
               to_regclass('public.worker_operator_audits')::oid AS operator_audits
    ),
    audit_fks AS (
        SELECT c.oid, c.conrelid
        FROM pg_catalog.pg_constraint AS c, ids
        WHERE c.contype = 'f' AND c.confrelid = ids.target AND c.conrelid IN (ids.credential_audits, ids.operator_audits)
          AND c.conkey = ARRAY[(SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                                WHERE a.attrelid = c.conrelid AND a.attname = 'credential_id' AND NOT a.attisdropped)]
          AND c.confkey = ARRAY[(SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                                 WHERE a.attrelid = ids.target AND a.attname = 'id' AND NOT a.attisdropped)]
    ),
    others AS (
        SELECT c.conname, c.conrelid
        FROM pg_catalog.pg_constraint AS c, ids
        WHERE c.contype = 'f' AND c.confrelid = ids.target AND c.oid NOT IN (SELECT audit_fks.oid FROM audit_fks)
    )
SELECT x.line
FROM (
    SELECT 0 AS o, 'S2|audit_keys=' || (SELECT count(*) FROM audit_fks)
           || '|credential_audits=' || (SELECT count(*) FROM audit_fks, ids WHERE audit_fks.conrelid = ids.credential_audits)
           || '|operator_audits=' || (SELECT count(*) FROM audit_fks, ids WHERE audit_fks.conrelid = ids.operator_audits)
           || '|other_keys=' || (SELECT count(*) FROM others) AS line
    UNION ALL
    SELECT 1, format('S2X|other_key=%I on %s', others.conname, others.conrelid::regclass) FROM others
) AS x
WHERE (SELECT CASE WHEN z.ok THEN 0 ELSE ('STOP-G2 ' || z.why)::int END
       FROM (SELECT t.bytes IS NOT NULL AND t.bytes <= 8388608 /*G2-T-CAP*/ AND k.bytes <= 268435456 /*G2-C-CAP*/
                    AND to_regclass('public.internal_service_credential_audits') IS NOT NULL
                    AND to_regclass('public.worker_operator_audits') IS NOT NULL
                    AND to_regclass('public.alembic_version') IS NOT NULL AS ok,
                    'target_bytes=' || coalesce(t.bytes::text, 'absent') || ' catalog_bytes=' || coalesce(k.bytes::text, 'null')
                    || ' audit_tables=' || (to_regclass('public.internal_service_credential_audits') IS NOT NULL)::text
                    || ',' || (to_regclass('public.worker_operator_audits') IS NOT NULL)::text
                    || ' alembic_version=' || (to_regclass('public.alembic_version') IS NOT NULL)::text AS why
             FROM (SELECT (SELECT pg_catalog.pg_relation_size(r.oid)
                                  + CASE WHEN r.reltoastrelid = 0 THEN 0 ELSE pg_catalog.pg_relation_size(r.reltoastrelid) END
                           FROM pg_catalog.pg_class AS r
                           WHERE r.oid = to_regclass('public.internal_service_credentials')) AS bytes) AS t,
                  (SELECT sum(pg_catalog.pg_relation_size(c.oid))::bigint AS bytes
                   FROM pg_catalog.pg_class AS c
                   WHERE c.oid IN ('pg_catalog.pg_class'::regclass, 'pg_catalog.pg_constraint'::regclass,
                                   'pg_catalog.pg_depend'::regclass, 'pg_catalog.pg_attribute'::regclass,
                                   'pg_catalog.pg_index'::regclass, 'pg_catalog.pg_type'::regclass,
                                   'pg_catalog.pg_trigger'::regclass, 'pg_catalog.pg_namespace'::regclass)
                      OR c.oid = to_regclass('public.alembic_version')) AS k) AS z) = 0
ORDER BY x.o, x.line;
-- stmt S3: the 0168 recursive pg_depend walk against the same closed allow-set.
WITH RECURSIVE
    ids AS (
        SELECT to_regclass('public.internal_service_credentials')::oid AS target,
               to_regclass('public.internal_service_credential_audits')::oid AS credential_audits,
               to_regclass('public.worker_operator_audits')::oid AS operator_audits
    ),
    audit_fks AS (
        SELECT c.oid, c.conrelid
        FROM pg_catalog.pg_constraint AS c, ids
        WHERE c.contype = 'f' AND c.confrelid = ids.target AND c.conrelid IN (ids.credential_audits, ids.operator_audits)
          AND c.conkey = ARRAY[(SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                                WHERE a.attrelid = c.conrelid AND a.attname = 'credential_id' AND NOT a.attisdropped)]
          AND c.confkey = ARRAY[(SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                                 WHERE a.attrelid = ids.target AND a.attname = 'id' AND NOT a.attisdropped)]
    ),
    ak AS (
        SELECT coalesce(array_agg(audit_fks.oid ORDER BY audit_fks.oid), '{}') AS audit_keys FROM audit_fks
    ),
    rel AS (
        SELECT c.reltype, c.reltoastrelid, t.typarray
        FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_type AS t ON t.oid = c.reltype, ids
        WHERE c.oid = ids.target
    ),
    own_indexes AS (
        SELECT i.indexrelid, regexp_replace(pg_catalog.pg_get_indexdef(i.indexrelid), ' INDEX [^ ]+ ON ', ' INDEX ON ') AS def
        FROM pg_catalog.pg_index AS i, ids
        WHERE i.indrelid = ids.target
    ),
    expected_indexes (def, n) AS (
        VALUES ('CREATE UNIQUE INDEX ON public.internal_service_credentials USING btree (id)', 1),
               ('CREATE UNIQUE INDEX ON public.internal_service_credentials USING btree (token_hash)', 2),
               ('CREATE INDEX ON public.internal_service_credentials USING btree (service_name, revoked_at)', 1)
    ),
    accepted_indexes AS (
        SELECT o.indexrelid
        FROM (SELECT own_indexes.*, row_number() OVER (PARTITION BY def ORDER BY indexrelid) AS k FROM own_indexes) AS o
        JOIN expected_indexes AS e ON e.def = o.def AND o.k <= e.n
    ),
    own_constraints AS (
        SELECT c.oid,
               c.contype::text || ':' || (SELECT string_agg(a.attname, ',' ORDER BY k.n)
                                    FROM unnest(c.conkey) WITH ORDINALITY AS k (attnum, n)
                                    JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.conrelid AND a.attnum = k.attnum)
               || CASE WHEN c.contype = 'f' THEN
                      (SELECT format('->%I.%I(', n.nspname, r.relname)
                       FROM pg_catalog.pg_class AS r JOIN pg_catalog.pg_namespace AS n ON n.oid = r.relnamespace
                       WHERE r.oid = c.confrelid)
                      || (SELECT string_agg(a.attname, ',' ORDER BY k.n)
                          FROM unnest(c.confkey) WITH ORDINALITY AS k (attnum, n)
                          JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.confrelid AND a.attnum = k.attnum)
                      || ')'
                  ELSE '' END AS signature
        FROM pg_catalog.pg_constraint AS c, ids
        WHERE c.conrelid = ids.target
    ),
    accepted_constraints AS (
        SELECT o.oid
        FROM (SELECT own_constraints.*, row_number() OVER (PARTITION BY signature ORDER BY oid) AS k FROM own_constraints) AS o
        WHERE o.k = 1 AND o.signature IN (
            'p:id', 'u:token_hash', 'f:created_by_user_id->public.users(id)',
            'n:id', 'n:service_name', 'n:token_hash', 'n:token_prefix', 'n:scopes', 'n:created_at')
        UNION ALL
        SELECT unnest(ak.audit_keys) FROM ak
    ),
    walk (classid, objid, objsubid) AS (
        SELECT d.classid, d.objid, d.objsubid
        FROM pg_catalog.pg_depend AS d, ids
        WHERE d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = ids.target
      UNION
        SELECT d.classid, d.objid, d.objsubid
        FROM pg_catalog.pg_depend AS d JOIN walk AS w ON d.refclassid = w.classid AND d.refobjid = w.objid, ak
        WHERE NOT (w.classid = 'pg_catalog.pg_constraint'::regclass AND w.objid = ANY (ak.audit_keys))
    ),
    bad AS (
        SELECT DISTINCT pg_catalog.pg_describe_object(w.classid, w.objid, w.objsubid) AS what
        FROM walk AS w, rel
        WHERE NOT (
            (w.classid = 'pg_catalog.pg_type'::regclass
                AND (w.objid IN (rel.reltype, rel.typarray)
                     OR w.objid IN (SELECT t.oid FROM pg_catalog.pg_type AS t WHERE t.typrelid = rel.reltoastrelid AND rel.reltoastrelid <> 0)))
            OR (w.classid = 'pg_catalog.pg_class'::regclass
                AND ((w.objid = rel.reltoastrelid AND rel.reltoastrelid <> 0)
                     OR w.objid IN (SELECT i.indexrelid FROM pg_catalog.pg_index AS i WHERE i.indrelid = rel.reltoastrelid AND rel.reltoastrelid <> 0)
                     OR w.objid IN (SELECT indexrelid FROM accepted_indexes)))
            OR (w.classid = 'pg_catalog.pg_constraint'::regclass AND w.objid IN (SELECT oid FROM accepted_constraints))
            OR (w.classid = 'pg_catalog.pg_trigger'::regclass
                AND w.objid IN (SELECT tg.oid FROM pg_catalog.pg_trigger AS tg
                                WHERE tg.tgisinternal AND tg.tgconstraint IN (SELECT oid FROM accepted_constraints)))
        )
    )
SELECT x.line
FROM (
    SELECT 0 AS o, 'S3|dependents=' || CASE WHEN (SELECT count(*) FROM bad) = 0 THEN 'none' ELSE (SELECT count(*) FROM bad)::text END AS line
    UNION ALL
    SELECT 1, 'S3X|' || bad.what FROM bad
) AS x
WHERE (SELECT CASE WHEN z.ok THEN 0 ELSE ('STOP-G3 ' || z.why)::int END
       FROM (SELECT t.bytes IS NOT NULL AND t.bytes <= 8388608 /*G3-T-CAP*/ AND k.bytes <= 268435456 /*G3-C-CAP*/
                    AND to_regclass('public.internal_service_credential_audits') IS NOT NULL
                    AND to_regclass('public.worker_operator_audits') IS NOT NULL
                    AND to_regclass('public.alembic_version') IS NOT NULL AS ok,
                    'target_bytes=' || coalesce(t.bytes::text, 'absent') || ' catalog_bytes=' || coalesce(k.bytes::text, 'null')
                    || ' audit_tables=' || (to_regclass('public.internal_service_credential_audits') IS NOT NULL)::text
                    || ',' || (to_regclass('public.worker_operator_audits') IS NOT NULL)::text
                    || ' alembic_version=' || (to_regclass('public.alembic_version') IS NOT NULL)::text AS why
             FROM (SELECT (SELECT pg_catalog.pg_relation_size(r.oid)
                                  + CASE WHEN r.reltoastrelid = 0 THEN 0 ELSE pg_catalog.pg_relation_size(r.reltoastrelid) END
                           FROM pg_catalog.pg_class AS r
                           WHERE r.oid = to_regclass('public.internal_service_credentials')) AS bytes) AS t,
                  (SELECT sum(pg_catalog.pg_relation_size(c.oid))::bigint AS bytes
                   FROM pg_catalog.pg_class AS c
                   WHERE c.oid IN ('pg_catalog.pg_class'::regclass, 'pg_catalog.pg_constraint'::regclass,
                                   'pg_catalog.pg_depend'::regclass, 'pg_catalog.pg_attribute'::regclass,
                                   'pg_catalog.pg_index'::regclass, 'pg_catalog.pg_type'::regclass,
                                   'pg_catalog.pg_trigger'::regclass, 'pg_catalog.pg_namespace'::regclass)
                      OR c.oid = to_regclass('public.alembic_version')) AS k) AS z) = 0
ORDER BY x.o, x.line;
-- stmt S4: data, reported (ruling B1): total rows and rows with revoked_at IS NULL.
SELECT x.line
FROM (
    SELECT 'S4|total=' || count(*) || '|unrevoked=' || count(*) FILTER (WHERE s.revoked_at IS NULL) AS line
    FROM public.internal_service_credentials AS s
) AS x
WHERE (SELECT CASE WHEN z.ok THEN 0 ELSE ('STOP-G4 ' || z.why)::int END
       FROM (SELECT t.bytes IS NOT NULL AND t.bytes <= 8388608 /*G4-T-CAP*/ AND k.bytes <= 268435456 /*G4-C-CAP*/
                    AND to_regclass('public.internal_service_credential_audits') IS NOT NULL
                    AND to_regclass('public.worker_operator_audits') IS NOT NULL
                    AND to_regclass('public.alembic_version') IS NOT NULL AS ok,
                    'target_bytes=' || coalesce(t.bytes::text, 'absent') || ' catalog_bytes=' || coalesce(k.bytes::text, 'null')
                    || ' audit_tables=' || (to_regclass('public.internal_service_credential_audits') IS NOT NULL)::text
                    || ',' || (to_regclass('public.worker_operator_audits') IS NOT NULL)::text
                    || ' alembic_version=' || (to_regclass('public.alembic_version') IS NOT NULL)::text AS why
             FROM (SELECT (SELECT pg_catalog.pg_relation_size(r.oid)
                                  + CASE WHEN r.reltoastrelid = 0 THEN 0 ELSE pg_catalog.pg_relation_size(r.reltoastrelid) END
                           FROM pg_catalog.pg_class AS r
                           WHERE r.oid = to_regclass('public.internal_service_credentials')) AS bytes) AS t,
                  (SELECT sum(pg_catalog.pg_relation_size(c.oid))::bigint AS bytes
                   FROM pg_catalog.pg_class AS c
                   WHERE c.oid IN ('pg_catalog.pg_class'::regclass, 'pg_catalog.pg_constraint'::regclass,
                                   'pg_catalog.pg_depend'::regclass, 'pg_catalog.pg_attribute'::regclass,
                                   'pg_catalog.pg_index'::regclass, 'pg_catalog.pg_type'::regclass,
                                   'pg_catalog.pg_trigger'::regclass, 'pg_catalog.pg_namespace'::regclass)
                      OR c.oid = to_regclass('public.alembic_version')) AS k) AS z) = 0;
ROLLBACK;
`

// card13532Want is what psql prints for the card on a database at 0167 with three rows, one unrevoked.
const card13532Want = `BEGIN
line
G0|cost_gate_ok=0
(1 row)
line
S1|login=worker_test|owner=worker_test|member=t|owner_credential_audits=worker_test|member_credential_audits=t|owner_operator_audits=worker_test|member_operator_audits=t|revisions=0066,0167
(1 row)
line
S2|audit_keys=2|credential_audits=1|operator_audits=1|other_keys=0
(1 row)
line
S3|dependents=none
(1 row)
line
S4|total=3|unrevoked=1
(1 row)
ROLLBACK
`

type card13532Out struct {
	rc, out, err string
}

// card13532Database is a scratch database at revision 0167, the revision below the drop; isolated is a private server
// for a cell that changes server-wide state (a role).
func card13532Database(t *testing.T, isolated bool) (downInstance, string, string) {
	t.Helper()
	chain, err := pgmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	k := -1
	for i, file := range chain {
		if file.Revision == "0167" {
			k = i + 1
		}
	}
	if k < 0 {
		t.Fatal("the chain has no revision 0167")
	}
	d := newDownInstance(t)
	if isolated {
		d = newIsolatedDownInstance(t)
	}
	uri := d.at(t, k)
	parsed, err := url.Parse(uri)
	if err != nil {
		t.Fatal(err)
	}
	return d, uri, strings.TrimPrefix(parsed.Path, "/")
}

// card13532Run runs the card text through the server's own psql, SQL on stdin, stdout and stderr in separate files.
func card13532Run(t *testing.T, d downInstance, database, login, password, name, sql string) card13532Out {
	t.Helper()
	ctx := context.Background()
	path := "/tmp/card13532-" + name
	if err := d.instance.Container.CopyToContainer(ctx, []byte(sql), path+".sql", 0o644); err != nil {
		t.Fatal(err)
	}
	sh := func(script string) string {
		code, reader, err := d.instance.Container.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
		if err != nil {
			t.Fatalf("%s: %v", script, err)
		}
		output, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
		if code != 0 {
			t.Fatalf("%s exited %d: %s", script, code, output)
		}
		return string(output)
	}
	rc := sh(`PGOPTIONS="-c statement_timeout=30000" PGPASSWORD=` + password + ` psql -h 127.0.0.1 -U ` + login + ` -d ` + database +
		` -X -A -F"|" -v ON_ERROR_STOP=1 -f - < ` + path + `.sql > ` + path + `.out 2> ` + path + `.err; echo "rc=$?"`)
	got := card13532Out{rc: strings.TrimSpace(rc), out: sh("cat " + path + ".out"), err: sh("cat " + path + ".err")}
	t.Logf("CARD-RC %s %s", name, got.rc)
	for _, line := range strings.Split(strings.TrimRight(got.out, "\n"), "\n") {
		t.Logf("CARD-OUT %s %s", name, line)
	}
	for _, line := range strings.Split(strings.TrimRight(got.err, "\n"), "\n") {
		t.Logf("CARD-ERR %s %s", name, line)
	}
	return got
}

func card13532Seed(t *testing.T, uri string) {
	t.Helper()
	if _, err := connect(t, uri).Exec(context.Background(), `INSERT INTO public.internal_service_credentials
	(id, service_name, token_hash, token_prefix, scopes, revoked_at, created_at)
SELECT gen_random_uuid(), 'svc-card-cell', 'hash-card-cell-' || n, 'svc_card_cell', '["card:read"]'::json,
	CASE WHEN n < 3 THEN now() - interval '1 hour' END, now()
FROM generate_series(1, 3) AS n`); err != nil {
		t.Fatal(err)
	}
}

// card13532Prefix is the WANT output of the first statements statements (G0 is statement 0).
func card13532Prefix(statements int) string {
	lines := strings.Split(card13532Want, "\n")
	return strings.Join(lines[:1+3*statements], "\n") + "\n"
}

func TestCard13532OwnerReadPrintsTheWantLines(t *testing.T) {
	sum := sha256.Sum256([]byte(card13532SQL))
	t.Logf("CARD-SHA256 %s", hex.EncodeToString(sum[:]))
	d, uri, database := card13532Database(t, false)
	card13532Seed(t, uri)
	got := card13532Run(t, d, database, "worker_test", "worker_test_password", "pass", card13532SQL)
	if got.rc != "rc=0" || got.out != card13532Want || got.err != "" {
		t.Fatalf("pass arm: %s\nout:\n%s\nerr:\n%s\nwant:\n%s", got.rc, got.out, got.err, card13532Want)
	}
	for n := 0; n <= 4; n++ {
		for _, limit := range []struct{ kind, value string }{{"T", "8388608"}, {"C", "268435456"}} {
			label := "G" + strconv.Itoa(n)
			marker := " /*" + label + "-" + limit.kind + "-CAP*/"
			t.Run(label+"-"+limit.kind, func(t *testing.T) {
				if c := strings.Count(card13532SQL, limit.value+marker); c != 1 {
					t.Fatalf("the card holds %q %d times, want once", limit.value+marker, c)
				}
				fired := strings.Replace(card13532SQL, limit.value+marker, "0"+marker, 1)
				got := card13532Run(t, d, database, "worker_test", "worker_test_password", "fire-"+label+"-"+limit.kind, fired)
				if got.rc != "rc=3" || !strings.Contains(got.err, "STOP-"+label+" ") || got.out != card13532Prefix(n) {
					t.Fatalf("gate %s %s: %s\nout:\n%s\nerr:\n%s", label, limit.kind, got.rc, got.out, got.err)
				}
			})
		}
	}
}

func TestCard13532OwnerReadPlantedForeignKeyIsNoRoll(t *testing.T) {
	d, uri, database := card13532Database(t, false)
	card13532Seed(t, uri)
	if _, err := connect(t, uri).Exec(context.Background(),
		`CREATE TABLE public.planted_card_reference (credential_id uuid REFERENCES public.internal_service_credentials (id))`); err != nil {
		t.Fatal(err)
	}
	got := card13532Run(t, d, database, "worker_test", "worker_test_password", "planted-fk", card13532SQL)
	if got.rc != "rc=0" || got.out == card13532Want || got.err != "" {
		t.Fatalf("planted fk: %s\nout:\n%s\nerr:\n%s", got.rc, got.out, got.err)
	}
	for _, text := range []string{
		"\nS2|audit_keys=2|credential_audits=1|operator_audits=1|other_keys=1\nS2X|other_key=planted_card_reference_credential_id_fkey on planted_card_reference\n",
		"\nS3X|constraint planted_card_reference_credential_id_fkey on table planted_card_reference\n",
	} {
		if !strings.Contains(got.out, text) {
			t.Errorf("planted fk: out does not hold %q:\n%s", text, got.out)
		}
	}
	if strings.Contains(got.out, "\nS3|dependents=none\n") {
		t.Errorf("planted fk: S3 reads none:\n%s", got.out)
	}
}

func TestCard13532OwnerReadPlantedViewIsNoRoll(t *testing.T) {
	d, uri, database := card13532Database(t, false)
	card13532Seed(t, uri)
	if _, err := connect(t, uri).Exec(context.Background(),
		`CREATE VIEW public.planted_card_view AS SELECT id, service_name FROM public.internal_service_credentials`); err != nil {
		t.Fatal(err)
	}
	got := card13532Run(t, d, database, "worker_test", "worker_test_password", "planted-view", card13532SQL)
	if got.rc != "rc=0" || got.out == card13532Want || got.err != "" {
		t.Fatalf("planted view: %s\nout:\n%s\nerr:\n%s", got.rc, got.out, got.err)
	}
	for _, text := range []string{
		"\nS2|audit_keys=2|credential_audits=1|operator_audits=1|other_keys=0\n",
		"\nS3X|rule _RETURN on view planted_card_view\n",
	} {
		if !strings.Contains(got.out, text) {
			t.Errorf("planted view: out does not hold %q:\n%s", text, got.out)
		}
	}
	if strings.Contains(got.out, "\nS3|dependents=none\n") {
		t.Errorf("planted view: S3 reads none:\n%s", got.out)
	}
}

func TestCard13532OwnerReadAbsentTableStopsAtG0(t *testing.T) {
	d, uri, database := card13532Database(t, false)
	if _, err := connect(t, uri).Exec(context.Background(), `DROP TABLE public.internal_service_credentials CASCADE`); err != nil {
		t.Fatal(err)
	}
	got := card13532Run(t, d, database, "worker_test", "worker_test_password", "absent", card13532SQL)
	if got.rc != "rc=3" || got.out != "BEGIN\n" || !strings.Contains(got.err, "STOP-G0 target_bytes=absent ") {
		t.Fatalf("absent table: %s\nout:\n%s\nerr:\n%s", got.rc, got.out, got.err)
	}
}
func TestCard13532OwnerReadOwnerMembership(t *testing.T) {
	d, uri, database := card13532Database(t, true)
	card13532Seed(t, uri)
	conn := connect(t, uri)
	exec := func(statements ...string) {
		t.Helper()
		for _, statement := range statements {
			if _, err := conn.Exec(context.Background(), statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	exec(`CREATE ROLE card_migrator LOGIN NOSUPERUSER PASSWORD 'card-cell-pass'`,
		`ALTER TABLE public.internal_service_credentials OWNER TO card_migrator`,
		`ALTER TABLE public.internal_service_credential_audits OWNER TO card_migrator`,
		`ALTER TABLE public.worker_operator_audits OWNER TO card_migrator`,
		`GRANT SELECT ON public.alembic_version TO card_migrator`)
	const superuserLine = "S1|login=worker_test|owner=worker_test|member=t|owner_credential_audits=worker_test|member_credential_audits=t|owner_operator_audits=worker_test|member_operator_audits=t|"
	for _, arm := range []struct {
		name  string
		setup []string
		line  string
	}{
		{"migrator-owns-all", nil,
			"S1|login=card_migrator|owner=card_migrator|member=t|owner_credential_audits=card_migrator|member_credential_audits=t|owner_operator_audits=card_migrator|member_operator_audits=t|"},
		{"owner-role-the-migrator-is-member-of", []string{
			`CREATE ROLE planted_card_group NOLOGIN`,
			`GRANT planted_card_group TO card_migrator`,
			`ALTER TABLE public.worker_operator_audits OWNER TO planted_card_group`},
			"S1|login=card_migrator|owner=card_migrator|member=t|owner_credential_audits=card_migrator|member_credential_audits=t|owner_operator_audits=planted_card_group|member_operator_audits=t|"},
		{"owner-role-the-migrator-is-not-member-of", []string{
			`CREATE ROLE planted_card_owner NOLOGIN`,
			`ALTER TABLE public.worker_operator_audits OWNER TO planted_card_owner`},
			"S1|login=card_migrator|owner=card_migrator|member=t|owner_credential_audits=card_migrator|member_credential_audits=t|owner_operator_audits=planted_card_owner|member_operator_audits=f|"},
	} {
		exec(arm.setup...)
		got := card13532Run(t, d, database, "card_migrator", "card-cell-pass", arm.name, card13532SQL)
		want := strings.Replace(card13532Want, superuserLine, arm.line, 1)
		if want == card13532Want || got.rc != "rc=0" || got.out != want || got.err != "" {
			t.Fatalf("%s: %s\nout:\n%s\nerr:\n%s\nwant:\n%s", arm.name, got.rc, got.out, got.err, want)
		}
	}
}
