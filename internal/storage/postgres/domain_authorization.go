package postgres

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/storage/roleacl"
)

// ErrPostureRefused reports that rolePostureQuery RAN SUCCESSFULLY and
// returned authorized=false: the calling role's live PostgreSQL grants
// disagree with its declared RolePosture manifest -- some required
// privilege is missing, some undeclared privilege is held in excess, or
// both. rolePostureQuery's single boolean does not say which; a caller that
// needs to know calls DiagnoseRolePosture next (see its doc comment).
//
// This is deliberately distinct from a query that never RAN at all
// (connection refused, auth failure, context deadline) -- those are a
// completely different incident from "the database answered and the
// answer was no," and before CHAOS-5435 both collapsed into the identical,
// un-actionable ErrUnavailable. Wraps ErrUnavailable so every existing
// errors.Is(err, ErrUnavailable) readiness caller keeps working unchanged.
var ErrPostureRefused = errors.New("postgres: role posture refused (live grants disagree with the declared manifest)")

// rolePostureQuery proves the connected identity holds exactly ONE role's
// declared semantic-runtime posture: the required_table_privileges and
// column_scoped_privileges manifests are query parameters (unnest-bound
// arrays), never literal VALUES lists, so the same ~230 lines of hardened
// predicate logic below run once per role rather than being copy-pasted per
// role. The expected role, River schema, and both manifests are query
// parameters, never interpolated identifiers or SQL text. Catalog predicates
// use effective privileges so inherited administrator or DDL access closes
// readiness as well as direct grants.
//
// One call proves one direction only: THIS role holds exactly its declared
// set, because every predicate that walks "other relations"
// (other_public_relations, river_relations, and the rest) asserts zero
// privilege of any kind, by any route, on anything outside the CALLING
// role's own manifest. It says nothing about any other role. The full
// cross-role property a multi-role deployment depends on — role A does not
// hold role B's exclusive privileges, AND role B does not hold role A's —
// only emerges from calling this once per role, each against that role's own
// accurate manifest: a privilege wrongly granted to the wrong role is caught
// exclusively by that WRONG role's own check finding an undeclared,
// unshared table, never by the role it was meant for. See CheckRolePosture's
// doc comment for the runtime story this depends on. No separate "and the
// other role does not hold it" check needs to exist in this query itself —
// but no single invocation of it proves that property alone, either.
const rolePostureQuery = `
WITH required_table_privileges(table_name, allow_insert, allow_update, allow_delete, retired, update_retired) AS (
	SELECT * FROM unnest($3::text[], $4::boolean[], $5::boolean[], $9::boolean[], $12::boolean[], $14::boolean[])
), required_tables AS (
	SELECT
		class.oid,
		required.table_name,
		required.allow_insert,
		required.allow_update,
		required.allow_delete,
		required.retired,
		required.update_retired
	FROM required_table_privileges AS required
	JOIN pg_catalog.pg_class AS class ON class.relname = required.table_name
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = class.relnamespace
	WHERE namespace.nspname = 'public'
		AND class.relkind IN ('r', 'p')
-- worker_job_completion_fences is deliberately NOT in required_table_privileges.
-- completed_at is server-owned (DEFAULT statement_timestamp()) and no domain
-- statement ever reads or writes it (joboutbox.MarkCompletionTx only inserts
-- completion_key; deletion is queue-side, queue_authorization.go). A
-- table-wide privilege would let the domain role forge completed_at and mint
-- a fence retention never reaps, so the domain role's posture here is
-- column-scoped instead of table-scoped, and required_table_privileges has
-- no way to express "this column only" — hence the separate CTEs below.
), column_scoped_privileges(table_name, column_name, privilege, retired) AS (
	SELECT * FROM unnest($6::text[], $7::text[], $8::text[], $13::boolean[])
), required_sequence_privileges(sequence_name) AS (
	SELECT * FROM unnest($10::text[])
), column_scoped_relations AS (
	SELECT DISTINCT class.oid, class.relname
	FROM pg_catalog.pg_class AS class
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = class.relnamespace
	WHERE namespace.nspname = 'public'
		AND class.relkind IN ('r', 'p')
		AND class.relname IN (SELECT table_name FROM column_scoped_privileges)
), column_scoped_privilege_types(privilege) AS (
	VALUES ('SELECT'), ('INSERT'), ('UPDATE'), ('REFERENCES')
), column_scoped_columns AS (
	-- Every real column of a column-scoped relation, so an excess privilege
	-- can be detected against the actual catalog rather than only against
	-- whichever columns already appear in a privileges catalog view.
	SELECT scoped.oid, scoped.relname, attribute.attname
	FROM column_scoped_relations AS scoped
	JOIN pg_catalog.pg_attribute AS attribute ON attribute.attrelid = scoped.oid
	WHERE attribute.attnum > 0
		AND NOT attribute.attisdropped
), other_public_relations AS (
	SELECT class.oid
	FROM pg_catalog.pg_class AS class
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = class.relnamespace
	WHERE namespace.nspname = 'public'
		AND class.relkind IN ('r', 'p', 'v', 'm', 'f')
		AND NOT EXISTS (
			SELECT 1
			FROM required_table_privileges AS required
			WHERE required.table_name = class.relname
		)
		AND NOT EXISTS (
			SELECT 1
			FROM column_scoped_privileges AS scoped
			WHERE scoped.table_name = class.relname
		)
), required_public_sequences AS (
	SELECT class.oid
	FROM pg_catalog.pg_class AS class
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = class.relnamespace
	WHERE namespace.nspname = 'public'
		AND class.relkind = 'S'
		AND class.relname IN (SELECT sequence_name FROM required_sequence_privileges)
), other_public_sequences AS (
	SELECT class.oid
	FROM pg_catalog.pg_class AS class
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = class.relnamespace
	WHERE namespace.nspname = 'public'
		AND class.relkind = 'S'
		AND class.relname NOT IN (SELECT sequence_name FROM required_sequence_privileges)
), river_relations AS (
	SELECT class.oid
	FROM pg_catalog.pg_class AS class
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = class.relnamespace
	WHERE namespace.nspname = $2
		AND class.relkind IN ('r', 'p', 'v', 'm', 'f')
), river_sequences AS (
	SELECT class.oid
	FROM pg_catalog.pg_class AS class
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = class.relnamespace
	WHERE namespace.nspname = $2
		AND class.relkind = 'S'
), river_functions AS (
	SELECT procedure.oid
	FROM pg_catalog.pg_proc AS procedure
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = procedure.pronamespace
	WHERE namespace.nspname = $2
), public_functions AS (
	SELECT procedure.oid
	FROM pg_catalog.pg_proc AS procedure
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = procedure.pronamespace
	WHERE namespace.nspname = 'public'
), required_function_signatures(signature) AS (
	SELECT * FROM unnest($11::text[])
), required_functions AS (
	SELECT procedure.oid, procedure.prosecdef, procedure.proacl, procedure.proowner
	FROM required_function_signatures AS required
	JOIN pg_catalog.pg_proc AS procedure
		ON procedure.oid = pg_catalog.to_regprocedure('public.' || required.signature)::oid
	JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = procedure.pronamespace
	WHERE namespace.nspname = 'public'
), member_roles AS (
	SELECT role.oid
	FROM pg_catalog.pg_roles AS role
	WHERE role.rolname <> current_user
` + governedRelationsCTESQL + `), caller_column_grants(table_name, column_name, privilege_type, is_grantable) AS MATERIALIZED (
	-- The table-level entries granted to the caller by name, expanded to
	-- every live column (what column_privileges shows for them) ...
	SELECT scoped.relname, attribute.attname, entry.privilege_type, entry.is_grantable
	FROM column_scoped_relations AS scoped
	JOIN pg_catalog.pg_class AS class ON class.oid = scoped.oid
	JOIN pg_catalog.pg_attribute AS attribute ON attribute.attrelid = scoped.oid
	CROSS JOIN LATERAL pg_catalog.aclexplode(COALESCE(
		class.relacl, pg_catalog.acldefault('r'::"char", class.relowner)
	)) AS entry
	WHERE attribute.attnum > 0
		AND NOT attribute.attisdropped
		AND entry.grantee = (SELECT oid FROM current_role_identity)
		AND entry.privilege_type IN ('INSERT', 'SELECT', 'UPDATE', 'REFERENCES')
	UNION
	-- ... and the column-level entries granted to it by name. UNION, not UNION ALL:
	-- the view dedupes a privilege that arrives both ways, and the rows are pinned
	-- against it (TestCallerColumnGrantsAreTheRowsInformationSchemaShowsForTheCaller).
	SELECT scoped.relname, attribute.attname, entry.privilege_type, entry.is_grantable
	FROM column_scoped_relations AS scoped
	JOIN pg_catalog.pg_attribute AS attribute ON attribute.attrelid = scoped.oid
	CROSS JOIN LATERAL pg_catalog.aclexplode(attribute.attacl) AS entry
	WHERE attribute.attacl IS NOT NULL
		AND attribute.attnum > 0
		AND NOT attribute.attisdropped
		AND entry.grantee = (SELECT oid FROM current_role_identity)
		AND entry.privilege_type IN ('INSERT', 'SELECT', 'UPDATE', 'REFERENCES')
)
SELECT
	` + roleacl.IdentityPredicateSQL + `
	AND EXISTS (
		SELECT 1
		FROM pg_catalog.pg_roles
		WHERE rolname = current_user
			AND rolcanlogin
			AND NOT rolsuper
			AND NOT rolcreatedb
			AND NOT rolcreaterole
			AND NOT rolreplication
			AND NOT rolbypassrls
	)
	AND NOT EXISTS (
		SELECT 1 FROM member_roles
		WHERE pg_has_role(current_user, oid, 'MEMBER')
	)
` + ownsNothingPredicateSQL + `	AND NOT has_database_privilege(current_user, current_database(), 'CREATE')
	AND NOT has_database_privilege(current_user, current_database(), 'TEMPORARY')
` + ambientGrantOptionSQL + `	AND NOT has_schema_privilege(current_user, 'public', 'CREATE')
	AND (
		-- A retired table may be gone (RolePosture.RetiredTables).
		SELECT count(*) FROM required_tables WHERE NOT retired
	) = (
		SELECT count(*) FROM required_table_privileges WHERE NOT retired
	)
	AND (
		SELECT count(*) FROM column_scoped_relations
	) = (
		SELECT count(DISTINCT table_name) FROM column_scoped_privileges
	)
	AND NOT EXISTS (
		-- Every declared column privilege must actually be held, and not
		-- carry the option to re-delegate it: an option-bearing privilege
		-- would otherwise pass unnoticed on a declared pair, letting the
		-- domain role hand fence access to another role or PUBLIC itself.
		-- A retired column privilege (RolePosture.RetiredColumns) may be absent; held, it is judged like any other.
		SELECT 1
		FROM column_scoped_privileges AS required
		JOIN column_scoped_relations AS scoped ON scoped.relname = required.table_name
		WHERE (NOT required.retired AND NOT has_column_privilege(
				current_user, scoped.oid, required.column_name, required.privilege
			))
			OR has_column_privilege(
				current_user, scoped.oid, required.column_name,
				required.privilege || ' WITH GRANT OPTION'
			)
	)
	AND NOT EXISTS (
		-- No column privilege beyond the declared set, catalog angle: reads the
		-- ACL entries granted to the caller BY NAME (the table-level ones
		-- expanded to every live column, plus each column's own) -- the rows
		-- information_schema.column_privileges shows for it, without that
		-- view's expansion of every relation in the database (CHAOS-6937).
		-- This alone is NOT
		-- sufficient — it is filtered to grants whose grantee literally is
		-- current_user, so it misses a column privilege the domain role
		-- holds only via PUBLIC or role membership. Kept as a second
		-- angle alongside the has_column_privilege sweep below, which
		-- resolves effective privilege and does not have that gap. A row
		-- with is_grantable = YES is excess even on a declared pair, since
		-- the declared posture never lets the role re-delegate its privilege.
		SELECT 1
		FROM caller_column_grants AS granted
		WHERE granted.is_grantable
			OR (
				NOT EXISTS (
					SELECT 1
					FROM column_scoped_privileges AS required
					WHERE required.table_name = granted.table_name
						AND required.column_name = granted.column_name
						AND required.privilege = granted.privilege_type
				)
				-- CHAOS-6747: on a table named in both manifests the table-wide
				-- ACL entries the flags declare are not column excess; the
				-- required_tables predicate below checks them against the flags.
				AND NOT EXISTS (
					SELECT 1
					FROM required_table_privileges AS mixed
					WHERE mixed.table_name = granted.table_name
						AND (
							granted.privilege_type = 'SELECT'
							OR (granted.privilege_type = 'INSERT' AND mixed.allow_insert)
							OR (granted.privilege_type = 'UPDATE' AND mixed.allow_update)
						)
			)
			)
	)
	AND NOT EXISTS (
		-- No column privilege beyond the declared set, effective-privilege
		-- angle: has_column_privilege resolves PUBLIC grants and role
		-- membership the same way has_any_column_privilege already does
		-- elsewhere in this query, so a column privilege granted to PUBLIC
		-- (e.g. on completed_at) is caught here even though the domain role
		-- was never named as grantee.
		SELECT 1
		FROM column_scoped_columns AS actual_column
		CROSS JOIN column_scoped_privilege_types AS privilege_type
		WHERE has_column_privilege(
				current_user, actual_column.oid, actual_column.attname, privilege_type.privilege
			)
			AND NOT EXISTS (
				SELECT 1
				FROM column_scoped_privileges AS required
				WHERE required.table_name = actual_column.relname
					AND required.column_name = actual_column.attname
					AND required.privilege = privilege_type.privilege
			)
			-- CHAOS-6747: same carve-out as the catalog angle above.
			AND NOT EXISTS (
				SELECT 1
				FROM required_table_privileges AS mixed
				WHERE mixed.table_name = actual_column.relname
					AND (
						privilege_type.privilege = 'SELECT'
						OR (privilege_type.privilege = 'INSERT' AND mixed.allow_insert)
						OR (privilege_type.privilege = 'UPDATE' AND mixed.allow_update)
					)
			)
	)
	AND NOT EXISTS (
		-- No table-wide privilege leakage on a column-scoped table.
		SELECT 1
		FROM column_scoped_relations AS scoped
		WHERE NOT EXISTS (
				SELECT 1 FROM required_table_privileges AS mixed
				WHERE mixed.table_name = scoped.relname
			)
			AND (has_table_privilege(current_user, scoped.oid, 'SELECT')
			OR has_table_privilege(current_user, scoped.oid, 'INSERT')
			OR has_table_privilege(current_user, scoped.oid, 'UPDATE')
			OR has_table_privilege(current_user, scoped.oid, 'DELETE')
			OR has_table_privilege(current_user, scoped.oid, 'TRUNCATE')
			OR has_table_privilege(current_user, scoped.oid, 'REFERENCES')
			OR has_table_privilege(current_user, scoped.oid, 'TRIGGER')
			OR CASE
				WHEN current_setting('server_version_num')::integer >= 170000
				THEN has_table_privilege(current_user, scoped.oid, 'MAINTAIN')
				ELSE false
			END)
	)
	AND NOT EXISTS (
		-- CHAOS-6747: on a table named in both manifests the table-wide SELECT
		-- implies SELECT on every column, so the two sweeps above skip SELECT
		-- there. A column-level SELECT entry for the caller or PUBLIC that the
		-- posture does not declare is still refused, so the entry cannot
		-- outlive a later REVOKE of the table-wide grant.
		SELECT 1
		FROM column_scoped_relations AS scoped
		JOIN required_table_privileges AS mixed ON mixed.table_name = scoped.relname
		JOIN pg_catalog.pg_attribute AS attribute ON attribute.attrelid = scoped.oid
		CROSS JOIN LATERAL pg_catalog.aclexplode(attribute.attacl) AS entry
		WHERE attribute.attacl IS NOT NULL
			AND attribute.attnum > 0
			AND NOT attribute.attisdropped
			AND entry.privilege_type = 'SELECT'
			AND entry.grantee IN (0, (SELECT oid FROM current_role_identity))
			AND NOT EXISTS (
				SELECT 1
				FROM column_scoped_privileges AS required
				WHERE required.table_name = scoped.relname
					AND required.column_name = attribute.attname
					AND required.privilege = 'SELECT'
			)
	)
	AND NOT EXISTS (
		-- The required-flag columns only capture whether the base privilege
		-- is held, so a role that holds a required privilege WITH GRANT OPTION
		-- passes the base check unchanged (having the option always implies
		-- having the plain privilege) and could re-delegate it to another
		-- role or to PUBLIC itself. Check the option explicitly wherever the
		-- base privilege is required; where it is not required, the
		-- plain-form mismatch above already fails closed, since holding the
		-- option implies holding the plain form too.
		--
		-- has_table_privilege('... WITH GRANT OPTION') only sees the option
		-- on a TABLE-level ACL entry, though: a column-level grant such as
		-- GRANT SELECT (id) ON integrations TO domain_runtime WITH GRANT
		-- OPTION is invisible to it (has_table_privilege never inspects
		-- column ACLs at all, with or without the option). The
		-- has_any_column_privilege calls below close that: they resolve
		-- effective privilege the same way has_any_column_privilege already
		-- does elsewhere in this query, so PUBLIC- or membership-held
		-- column-level options are caught too, not just ones granted
		-- directly to the role by name.
		SELECT 1
		FROM required_tables AS required
		LEFT JOIN relation_held AS on_table ON on_table.oid = required.oid
		LEFT JOIN column_held AS on_columns ON on_columns.oid = required.oid
		CROSS JOIN LATERAL (
			-- what has_table_privilege sees, and what has_any_column_privilege
			-- sees (the table-level entry OR any column's)
			SELECT COALESCE(on_table.privileges, '{}'::text[]) AS table_level,
				COALESCE(on_table.privileges, '{}'::text[]) || COALESCE(on_columns.privileges, '{}'::text[]) AS any_column
		) AS held
		-- A retired table on which nothing at all is held passes; one with any
		-- privilege is judged exactly like any other required table below.
		WHERE NOT (required.retired AND cardinality(held.any_column) = 0)
		AND (NOT ('SELECT' = ANY (held.table_level))
			OR 'SELECT WITH GRANT OPTION' = ANY (held.table_level)
			OR 'SELECT WITH GRANT OPTION' = ANY (held.any_column)
			OR ('INSERT' = ANY (held.table_level)) <> required.allow_insert
			OR (
				NOT required.allow_insert
				AND 'INSERT' = ANY (held.any_column)
				-- CHAOS-10993: the INSERT twin of the UPDATE carve-out below.
				-- A mixed table's column INSERT the posture declares is held
				-- on top of the table-wide flags; the column sweeps above
				-- still refuse an INSERT on any column that is not declared.
				AND NOT EXISTS (
					SELECT 1
					FROM column_scoped_privileges AS declared
					WHERE declared.table_name = required.table_name
						AND declared.privilege = 'INSERT'
				)
			)
			OR (
				required.allow_insert
				AND (
					'INSERT WITH GRANT OPTION' = ANY (held.table_level)
					OR 'INSERT WITH GRANT OPTION' = ANY (held.any_column)
				)
			)
			-- RolePosture.RetiredTableUpdates: a retired table-wide UPDATE may be held (exactly, no option) or absent.
			OR (NOT required.update_retired AND ('UPDATE' = ANY (held.table_level)) <> required.allow_update)
			-- A retired UPDATE may not be held on columns alone.
			OR (required.update_retired AND 'UPDATE' = ANY (held.any_column) AND NOT 'UPDATE' = ANY (held.table_level))
			OR (
				NOT required.allow_update
				AND 'UPDATE' = ANY (held.any_column)
				-- CHAOS-6747: a table named in BOTH manifests is mixed: its
				-- table-wide flags govern the table-wide ACL, and a column
				-- UPDATE the posture declares is held on top of them. The
				-- column sweeps above still refuse an UPDATE on any column
				-- that is not declared.
				AND NOT EXISTS (
					SELECT 1
					FROM column_scoped_privileges AS declared
					WHERE declared.table_name = required.table_name
						AND declared.privilege = 'UPDATE'
				)
			)
			OR (
				(required.update_retired OR required.allow_update)
				AND (
					'UPDATE WITH GRANT OPTION' = ANY (held.table_level)
					OR 'UPDATE WITH GRANT OPTION' = ANY (held.any_column)
				)
			)
			OR ('DELETE' = ANY (held.table_level)) <> required.allow_delete
			OR (
				required.allow_delete
				AND 'DELETE WITH GRANT OPTION' = ANY (held.table_level)
			)
			OR 'TRUNCATE' = ANY (held.table_level)
			OR 'REFERENCES' = ANY (held.table_level)
			OR 'REFERENCES' = ANY (held.any_column)
			OR 'TRIGGER' = ANY (held.table_level)
			OR 'MAINTAIN' = ANY (held.table_level))
	)
	AND NOT EXISTS (
		SELECT 1
		FROM other_public_relations AS other
		WHERE EXISTS (
				SELECT 1 FROM relation_held AS on_table
				WHERE on_table.oid = other.oid
					AND on_table.privileges && ARRAY[
						'SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER', 'MAINTAIN'
					]
			)
			OR EXISTS (
				SELECT 1 FROM column_held AS on_columns
				WHERE on_columns.oid = other.oid
					AND on_columns.privileges && ARRAY['SELECT', 'INSERT', 'UPDATE', 'REFERENCES']
			)
	)
	AND (SELECT count(*) FROM required_public_sequences) =
		(SELECT count(*) FROM required_sequence_privileges)
	AND NOT EXISTS (
		SELECT 1
		FROM required_public_sequences AS required
		LEFT JOIN relation_held AS held ON held.oid = required.oid
		WHERE NOT ('USAGE' = ANY (COALESCE(held.privileges, '{}'::text[])))
			OR 'USAGE WITH GRANT OPTION' = ANY (COALESCE(held.privileges, '{}'::text[]))
			OR 'SELECT' = ANY (COALESCE(held.privileges, '{}'::text[]))
			OR 'UPDATE' = ANY (COALESCE(held.privileges, '{}'::text[]))
	)
	AND NOT EXISTS (
		SELECT 1
		FROM other_public_sequences AS other
		JOIN relation_held AS held ON held.oid = other.oid
		WHERE held.privileges && ARRAY['USAGE', 'SELECT', 'UPDATE']
	)
	AND NOT has_schema_privilege(current_user, $2, 'USAGE')
	-- Mirrors the public-schema CREATE check above: migrate.go revokes ALL
	-- privileges on the River schema from the domain role, so this should
	-- never be reachable in practice, but this assertion exists to verify
	-- posture independently of what a migration claims to have done, and it
	-- already refuses to take that on trust for the public schema.
	AND NOT has_schema_privilege(current_user, $2, 'CREATE')
	AND NOT EXISTS (
		SELECT 1
		FROM river_relations AS river
		WHERE EXISTS (
				SELECT 1 FROM relation_held AS on_table
				WHERE on_table.oid = river.oid
					AND on_table.privileges && ARRAY[
						'SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER', 'MAINTAIN'
					]
			)
			OR EXISTS (
				SELECT 1 FROM column_held AS on_columns
				WHERE on_columns.oid = river.oid
					AND on_columns.privileges && ARRAY['SELECT', 'INSERT', 'UPDATE', 'REFERENCES']
			)
	)
	AND NOT EXISTS (
		SELECT 1
		FROM river_sequences AS river
		JOIN relation_held AS held ON held.oid = river.oid
		WHERE held.privileges && ARRAY['USAGE', 'SELECT', 'UPDATE']
	)
	AND NOT EXISTS (
		SELECT 1
		FROM river_functions AS river
		JOIN pg_catalog.pg_proc AS procedure ON procedure.oid = river.oid
		CROSS JOIN LATERAL pg_catalog.aclexplode(COALESCE(
			procedure.proacl, pg_catalog.acldefault('f'::"char", procedure.proowner)
		)) AS entry
		WHERE entry.privilege_type = 'EXECUTE'
			AND entry.grantee IN (0, (SELECT oid FROM current_role_identity))
	)
	AND NOT EXISTS (
		-- EXECUTE on a public function is refused for PUBLIC always, and for
		-- the caller unless the posture declares the function.
		SELECT 1
		FROM public_functions AS public_function
		JOIN pg_catalog.pg_proc AS procedure ON procedure.oid = public_function.oid
		CROSS JOIN LATERAL pg_catalog.aclexplode(COALESCE(
			procedure.proacl, pg_catalog.acldefault('f'::"char", procedure.proowner)
		)) AS entry
		WHERE entry.privilege_type = 'EXECUTE'
			AND (
				entry.grantee = 0
				OR (
					entry.grantee = (SELECT oid FROM current_role_identity)
					AND public_function.oid NOT IN (SELECT oid FROM required_functions)
				)
			)
	)
	-- Every declared function exists, is SECURITY DEFINER, and the caller
	-- holds EXECUTE on it by name and without the option to re-delegate it.
	AND (SELECT count(*) FROM required_functions) =
		(SELECT count(*) FROM required_function_signatures)
	AND NOT EXISTS (
		SELECT 1
		FROM required_functions AS required
		WHERE NOT required.prosecdef
			OR NOT EXISTS (
				SELECT 1
				FROM pg_catalog.aclexplode(COALESCE(
					required.proacl, pg_catalog.acldefault('f'::"char", required.proowner)
				)) AS entry
				WHERE entry.privilege_type = 'EXECUTE'
					AND entry.grantee = (SELECT oid FROM current_role_identity)
			)
			OR EXISTS (
				SELECT 1
				FROM pg_catalog.aclexplode(COALESCE(
					required.proacl, pg_catalog.acldefault('f'::"char", required.proowner)
				)) AS entry
				WHERE entry.grantee = (SELECT oid FROM current_role_identity)
					AND entry.is_grantable
			)
	)`

// TablePrivilege declares the exact table-level privileges one role's
// posture requires for one table. SELECT is always implied and always
// required; AllowInsert/AllowUpdate/AllowDelete state whether INSERT/UPDATE/
// DELETE must additionally be held. Every other table-level privilege
// (TRUNCATE, REFERENCES, TRIGGER, MAINTAIN) must always be absent, and
// rolePostureQuery checks that unconditionally — it is never expressible as
// "allowed" through this type.
type TablePrivilege struct {
	TableName   string
	AllowInsert bool
	AllowUpdate bool
	AllowDelete bool
}

// ColumnPrivilege declares a single column-scoped privilege one role's
// posture requires, for a table that is deliberately NOT granted at the
// table level — see worker_job_completion_fences below for why: a
// server-owned column must never become reachable through a table-wide
// grant just because some other column on the same table legitimately
// needs one.
//
// A table may also appear in RequiredTables (CHAOS-6747). It is then mixed:
// RequiredTables states its table-wide privileges and ColumnScoped adds
// column privileges on top of them (integration_credentials: table-wide
// SELECT, column-scoped UPDATE of is_active, updated_at and the last_test_* result). Any column
// privilege not declared there, and any table-wide privilege beyond the
// flags, is refused.
type ColumnPrivilege struct {
	TableName  string
	ColumnName string
	Privilege  string
}

// RolePosture is the complete, declared semantic-runtime privilege manifest
// one role is expected to hold: exactly this, at both table and column
// granularity, and — via rolePostureQuery's own catch-all predicates —
// nothing else in the public or River schema. A role's manifest must omit
// every table and column that belongs exclusively to another role in the
// same deployment; see the package doc on rolePostureQuery for why that is
// what makes cross-role attribution hold without a separate check.
type RolePosture struct {
	RequiredTables    []TablePrivilege
	ColumnScoped      []ColumnPrivilege
	RequiredSequences []string
	// RequiredFunctions are public SECURITY DEFINER functions the role must
	// hold EXECUTE on (without grant option), by regprocedure signature, e.g.
	// "name(text)". EXECUTE on any other public function stays refused, and
	// PUBLIC may never hold EXECUTE on one of these.
	RequiredFunctions []string
	// RetiredTables names RequiredTables entries no code of the role uses any
	// more. The migration still grants them exactly, so a binary that does
	// use one stays ready while a roll replaces it; readiness accepts the
	// table dropped, no privilege held on it (by any route), or exactly the
	// declared flags. A partial or wider grant is refused, as for any row.
	RetiredTables []string
	// RetiredColumns names ColumnScoped entries no code of the role uses any
	// more: the column-grant twin of RetiredTables. The migration still grants
	// them; readiness accepts each held exactly or not held. A grant option on
	// one, or any undeclared column privilege, is refused as before.
	RetiredColumns []ColumnPrivilege
	// RetiredTableUpdates names RequiredTables entries whose table-wide UPDATE no
	// code of the role uses any more, while the table stays. The entry still
	// declares AllowUpdate, so the migration (which reads only the
	// RequiredTables flags) grants it as before; readiness and
	// DiagnoseRolePosture accept it held exactly (no grant option) or not held.
	// A column UPDATE without the table-wide one is refused, as is any other
	// privilege the entry does not declare.
	RetiredTableUpdates []string
	// AlsoAccepted are whole manifests readiness (CheckRolePosture) accepts in place of this one: the login passes when
	// it holds exactly this manifest or exactly one of them. Each is judged on its own, so a mix of two is refused. The
	// River migration and DiagnoseRolePosture read this manifest only.
	AlsoAccepted []RolePosture
}

// domainPosture is the domain runtime role's declared manifest under the
// Option B two-role split. Table set and flags come from the role-partition
// manifest (removed in e23ede618; see git history at eda2d6b91)
// (grant-deriver tool derivation + hand-verified Go source), the sole
// authority for role/privilege attribution — not this comment, and not any
// earlier revision of it.
//
//   - worker_job_routes, scheduled_sync_occurrences, and
//     fixed_schedule_occurrences moved OUT of this posture entirely: the
//     manifest attributes all three exclusively to the coordinator role (see
//     coordinatorPosture below). scheduled_jobs is deliberately dual-role and
//     SELECT-only here because the native sync-coverage projector reads its
//     schedule facts while the coordinator remains its only writer.
//   - sync_configurations: table-wide SELECT plus a column-scoped UPDATE of
//     the four last_sync_* columns finalize stamps (CHAOS-4215). The
//     row-locking writes on this table belong to the coordinator-side
//     scheduler code, not the domain worker.
//   - integration_sources, integration_datasets, sync_runs, and sync_run_units
//     require INSERT as of CHAOS-3145: the native scheduler materializer keeps
//     PagerDuty inventory repair and its FK-dependent graph in one domain
//     transaction. Existing worker-side UPDATE remains unchanged.
//     sync_runs was previously widened from {SELECT} to {SELECT, UPDATE}: it is one of the
//     six dual-grant ("both") tables — the domain side genuinely holds
//     UPDATE via Fanout's `FOR SHARE` and the providersync hot path, not just
//     an implied SELECT.
//   - organizations, sync_dispatch_transport_routes, sync_dispatch_outbox,
//     sync_run_units, worker_job_runs are the remaining five of the six
//     dual-grant tables: each is declared here with the domain role's own
//     flags, and again in coordinatorPosture with the coordinator's — see
//     CheckRolePosture's doc comment for why a table required by two roles is
//     not a leak as long as each role's own manifest states it accurately.
//   - sync_run_reference_discoveries, sync_run_post_dispatches and job_runs
//     joined that dual-grant set under CHAOS-4209, and sync_configurations and
//     backfill_jobs each gained a domain-side UPDATE there. All five changes
//     are driven by the CHAOS-4175 native ports of reference discovery and
//     finalize_sync_run
//     (internal/syncdispatchruntime/native_reference_discovery.go,
//     native_finalize_sync_run.go), which run on pools.Domain
//     (internal/workerservice/sync_dispatch.go:340,374) while issuing statements
//     the domain role had no grant for. The coordinator side of the three newly
//     dual-grant tables is UNCHANGED: reference discoveries and job_runs keep
//     the coordinator's INSERT (it opens those ledgers), post dispatches keeps
//     its SELECT, and the domain role gets only what its own statement set
//     proves. The flags are not derived from this prose or from the ticket:
//     they are what
//     internal/syncdispatchruntime/domain_role_statement_privileges_integration_test.go
//     permits, by running those services' real entry points as the real
//     restricted role. Widening any of them further fails nothing here and
//     everything there.
//   - sync_compute_checkpoints is NOT dual-grant. It appeared in no role's
//     manifest at all before CHAOS-4209 — the grant existed for nobody — and it
//     is declared here only, as a column-scoped INSERT without SELECT
//     (CHAOS-4215), because the finalize service is its only writer and
//     nothing on this role reads it.
//   - tier_limits joins the dual-grant set, SELECT-only, driven by CHAOS-4175
//     family 3 (native dispatch_sync_run): DispatchGuard's total-cap check
//     (internal/syncdispatchruntime/dispatch_guard.go) ran on
//     pools.Domain via loadPlanLimits and read it for limit-override fallback
//     keys (that check now reads the opt-in SYNC_RUN_MAX_UNITS
//     env value only; the grant stays as it was), alongside
//     organizations/org_licenses (both already domain-granted). This is NOT a
//     move out of coordinatorPosture: loadPlanLimits is the SAME function the
//     coordinator-side scheduler materializer already calls in its own
//     transaction (materializer.go:600), so the coordinator keeps its existing
//     grant unchanged — verified by reading that call site before proposing
//     dual-grant rather than move, the same discipline CHAOS-4209's own three
//     additions above document. Caught by
//     internal/syncdispatchruntime/domain_role_statement_privileges_integration_test.go's
//     TestNativeDispatchSyncRunExecutesEntirelyAsTheDomainRole on its first
//     run — this ticket's thesis proven a fifth time, on a call site only
//     family 3 reaches.
//   - remaining_metric_runs, remaining_metric_partitions,
//     work_graph_execution_requests, daily_metrics_partitions,
//     daily_metrics_runs: genuine read-modify-write callers reached from the
//     worker's post-sync fanout, not just row locking.
//   - work_graph_execution_ledger: the ledger half of the same Claim
//     transaction as work_graph_execution_requests (an upsert keyed on
//     request_id; see internal/jobs/workgraph/postgres.go Claim/transition).
//     The upsert's conflict-target arm re-reads the existing row, so SELECT
//     is a real requirement here, not just rolePostureQuery's
//     insert-without-select limitation.
//   - external_ingest_batch_payloads, external_ingest_batches,
//     provider_rate_limit_observations, dev_conversations: the four tables
//     needing AllowDelete
//     — all domain-role retention/cleanup callers
//     (internal/streamhandlers/external_postgres.go,
//     internal/jobs/system/retention_postgres.go).
//     provider_rate_limit_observations also needs INSERT: the provider-unit
//     rate-limit deferral writes its observation row in its own transaction
//     (internal/providersync DeferForRateLimit).
//     dev_conversations also needs UPDATE solely for PostgreSQL's
//     SELECT ... FOR UPDATE row lock; no retention statement updates a
//     conversation column. dev_conversation_tombstones is the corresponding
//     insert-once lifecycle ledger and needs SELECT+INSERT only.
//
// worker_job_completion_fences is deliberately NOT in RequiredTables:
// completed_at is server-owned (DEFAULT statement_timestamp()) and no domain
// statement ever reads or writes it (joboutbox.MarkCompletionTx only inserts
// completion_key; deletion is queue-side, queue_authorization.go). A
// table-wide privilege would let the domain role forge completed_at and mint
// a fence retention never reaps, so its posture is column-scoped instead —
// hence ColumnScoped below rather than a RequiredTables row.
//
// The manifest's "possible 2nd reacher" flag on this table (a coordinator-side
// call into the same helper, unresolved by the grant-deriver tool) was once
// dismissed here as a false positive on the strength of a grep across
// internal/scheduler/fixed for MarkCompletionTx/worker_job_completion_fences.
// That dismissal was WRONG, and CHAOS-3114 corrected it: the grep was scoped
// to one package while the reach is transitive. The fixed engine's fan-out
// producer calls remaining.PostgresStore.StartRunTx and
// workgraph.RequestWriter.WriteTx, and BOTH call joboutbox.MarkCompletionTx on
// their already-succeeded replay arm. The flag was real. It is now declared on
// the coordinator side too (see coordinatorPosture's ColumnScoped below); the
// domain side is unchanged, and this is a second column-scoped role on one
// table, not a domain-posture change.
func domainPosture() RolePosture {
	return RolePosture{
		RequiredTables: []TablePrivilege{
			{"integrations", false, false, false},
			// CHAOS-8785: the schema gate reads the recorded migration revisions (revision ids
			// only). It stays after integrations: the grant-matrix oracle takes the first rows
			// and grants on their id column, which this table lacks.
			{"alembic_version", false, false, false},
			{"integration_sources", true, true, false},
			{"integration_datasets", true, true, false},
			// CHAOS-6747: SELECT table-wide; the one write is the column-scoped
			// UPDATE (is_active, updated_at) in ColumnScoped below, so a deleted
			// GitHub App installation can deactivate its credential while
			// credentials_encrypted stays unwritable by the worker.
			{"integration_credentials", false, false, false},
			// CHAOS-6695: the webhook worker routes a GitHub delivery through
			// its installation's org (SELECT) and upserts the installation on
			// installation/marketplace events (INSERT ... ON CONFLICT DO
			// NOTHING, then UPDATE). Not a coordinator table.
			{"github_app_installations", true, true, false},
			// CHAOS-6695: the webhook worker records one scoped-sync request
			// per delivery (INSERT ... ON CONFLICT (delivery_id) DO NOTHING);
			// the scheduler, on the coordinator role, mints and deletes it.
			{"webhook_sync_requests", true, false, false},
			// Provider-sync workers resolve tokenless PagerDuty OAuth descriptors
			// through this encrypted token row and atomically rotate an expiring
			// token. They need no INSERT or DELETE authority.
			{"provider_oauth_credentials", false, true, false},
			// CHAOS-12010: the revocation worker claims a pending row (SELECT ...
			// FOR UPDATE), then deletes it once sent or records a refused attempt
			// (UPDATE attempts/last_error/updated_at). It never queues one: no INSERT.
			{"provider_oauth_revocations", false, true, true},
			// The daily metrics finalize upserts one row per organization (the activity
			// projection the auth plane reads for the login organization choice):
			// INSERT ... ON CONFLICT DO UPDATE, never DELETE (the row goes with its
			// organization by foreign key).
			{"org_activity", true, true, false},
			{"sync_runs", true, true, false},
			// CHAOS-10014: the cancel-request worker claims a pending row and closes it
			// (UPDATE claimed_at, attempts, status, outcome, error_code, completed_at).
			// The api role inserts the row; nothing on this role inserts or deletes one.
			{"sync_run_cancel_requests", false, true, false},
			{"sync_dispatch_transport_routes", false, false, false},
			{"sync_run_units", true, true, false},
			// CHAOS-4209, the reference-discovery ledger. SELECT+INSERT+UPDATE
			// and no DELETE: the row is created PLANNED on first sight
			// (ensureReferenceDiscoveryLedger's `ON CONFLICT (sync_run_id) DO
			// UPDATE`, which needs UPDATE as well as INSERT), claimed and
			// heartbeated in place, and stamped terminal. Nothing removes it --
			// it IS the durable evidence that discovery ran.
			{"sync_run_reference_discoveries", true, true, false},
			// CHAOS-4209, the once-only post-dispatch ledger. INSERT, no
			// table-wide UPDATE: native_finalize_sync_run.go inserts one row and
			// treats the 23505 as "already dispatched by an earlier finalize", so
			// a bug that tried to re-open a dispatch would be refused by the
			// database. The fan-out's outcome stamp is the only UPDATE, and it is
			// column-scoped below (post_sync_outcome, post_sync_committed_at):
			// id, org_id, sync_run_id, kind, dispatched_at and recorded_at stay
			// insert-once. SELECT is a real requirement: the fan-out's outcome
			// stamp (native_post_sync.go recordPostSyncOutcome) reads the row by
			// sync_run_id/org_id/kind before it updates it.
			{"sync_run_post_dispatches", true, false, false},
			// CHAOS-4114: the executed-proof ledger is the maintained
			// projection of sync_run_units the CHAOS-4060 gate now reads
			// instead of rescanning that table. It is written by the same
			// domain transactions that write the units it summarizes -- the
			// scheduler materializer's plan INSERT stamps "attempted", the
			// provider-unit completion stamps "proven" -- and read by the
			// scheduler's own refresh, all on the domain role. Nothing ever
			// deletes a row: the ledger is monotone by construction (proof
			// does not stop being true), so DELETE stays off and a bug that
			// tried to un-prove a route would be refused by the database.
			{"sync_executed_proof_ledger", true, true, false},
			// Chunked provider routes write a small tenant/generation checkpoint
			// and immutable prepared normalized sidecars. The checkpoint advances
			// in place; sidecars transition pending -> writing -> committed and
			// are deleted with the owning unit on successful completion.
			{"sync_run_unit_chunk_checkpoints", true, true, true},
			{"sync_run_unit_effect_chunks", true, true, true},
			// Prepared recovery snapshots are transient state: written once when
			// a route's
			// manifest is prepared, read back on recovery, and cleared in the
			// same transaction that completes the unit SUCCESSFULLY. A failed
			// or retrying unit deliberately keeps its snapshot, so "cleared on
			// any terminal transition" would be wrong. Nothing ever updates a
			// snapshot in place, so UPDATE stays off -- and note that means no
			// row-locking clause can be used against this table either, since
			// PostgreSQL treats FOR UPDATE/FOR SHARE as UPDATE-class
			// privileges. See loadPreparedRouteSnapshotRowSQL.
			{"sync_run_unit_effect_snapshots", true, false, true},
			// DELETE as of CHAOS-6622: Jira source discovery moves a renamed
			// project's watermarks to its new key and drops the old row when
			// the new key already has one (discovery.py's
			// _migrate_jira_watermarks_on_rename).
			{"sync_watermarks", true, true, true},
			{"sync_dispatch_outbox", true, true, false},
			{"worker_job_outbox", true, false, false},
			// The heavy worker's categorization on an org's own model reserves
			// a budget row (llmbudget.PgStore.Admit: INSERT) and settles it
			// (Settle: the column-scoped UPDATE below). The stale-reservation
			// job (CHAOS-9476) only reads. No DELETE and no table-wide UPDATE.
			{"byo_llm_budget_reservations", true, false, false},
			// SELECT table-wide; the one write is stampCanonicalSyncConfig's
			// last_sync_* stamp, column-scoped below (CHAOS-4215), so the worker
			// cannot rewrite sync_targets, sync_options, is_active or
			// integration_id.
			{"sync_configurations", false, false, false},
			// The native sync-coverage projector reads schedule facts. The report
			// worker also clears next_run_at after a terminal scheduled run so the
			// fixed scheduler recomputes the next cron instant.
			{"scheduled_jobs", false, true, false},
			// Read only: terminal report handling follows the immutable occurrence
			// link to the scheduled_jobs row it is allowed to invalidate.
			{"scheduled_report_occurrences", false, false, false},
			// UPDATE as of CHAOS-4209: observeTerminalSyncRun
			// (native_finalize_sync_run.go:628) terminalizes the backfill rows a
			// finished sync run owns, matched by celery_task_id. INSERT stays
			// off -- the domain worker never creates a backfill job.
			{"backfill_jobs", false, true, false},
			// UPDATE as of CHAOS-4209, and UPDATE only: the same
			// observeTerminalSyncRun (native_finalize_sync_run.go:659) closes the
			// in-flight JobRun rows this sync run owns. The coordinator side
			// keeps INSERT (it is the one that opens them); the domain worker
			// must never be able to mint a job run of its own.
			{"job_runs", false, true, false},
			{"sync_coverage_projections", true, true, false},
			{"organizations", false, false, false},
			// The native phone-home heartbeat appends its own audit_logs row;
			// it never edits the trail, so audit_logs stays without UPDATE or DELETE.
			{"audit_logs", true, false, false},
			{"remaining_metric_runs", true, true, false},
			{"remaining_metric_partitions", true, true, false},
			{"work_graph_execution_requests", true, true, false},
			{"work_graph_execution_ledger", true, true, false},
			{"billing_notifications", false, false, false},
			{"daily_metrics_partitions", true, true, false},
			{"daily_metrics_runs", true, true, false},
			// CHAOS-4405: the finalize-redrive provenance ledger. INSERT
			// (redriveOneFinalizeForRange's provenance row, redrive.go) and
			// UPDATE (CompleteFinalize/ReleaseFinalize's own close-out, and
			// ReconcileOrphanedFinalizeRedriveRuns's 'closed_orphaned'
			// close-out, postgres.go/redrive.go) -- both only ever transition
			// an existing row's status/closed_at from 'open'. No DELETE: the
			// ledger is append-only by construction, matching every other
			// audit-trail table in this manifest.
			{"daily_metrics_finalize_redrive_events", true, true, false},
			// CHAOS-4459: the partition-recompute provenance ledger.
			// INSERT-only (redriveOnePartitionsForRange's provenance row,
			// partition_recompute.go) -- unlike the finalize-redrive ledger
			// above, no code path ever updates a row after insert, so no
			// UPDATE grant.
			{"daily_metrics_partition_recompute_events", true, false, false},
			// The compatibility-bridge execution ledger. UPDATE only, never
			// INSERT: the domain worker never opens a new ledger row (that
			// bridge is gone), it only settles a row an operator's repair tool
			// already left at retry_authorized once the run/partition it was
			// blocking finishes (CompleteFinalize/CompletePartition,
			// postgres.go). No DELETE: this ledger is retained, not reaped, by
			// this role.
			{"metric_compatibility_executions", false, true, false},
			{"dev_conversations", false, true, true},
			{"dev_conversation_tombstones", true, false, false},
			{"external_ingest_batch_payloads", false, false, true},
			{"external_ingest_batches", false, true, true},
			// AllowUpdate since CHAOS-5296: the native external-recompute drain
			// claims and terminalizes these rows itself (bridge_pending ->
			// bridge_claimed -> bridge_dispatched/bridge_failed). Still no
			// DELETE -- the ledger is dispatch evidence, and only retention
			// removes it.
			{"external_ingest_recompute_jobs", true, true, false},
			{"external_ingest_rejections", true, false, false},
			{"external_ingest_sources", false, false, false},
			// Deliberately SELECT-only, and CHAOS-4209 KEPT it that way. The
			// CHAOS-4175 reference-discovery port reached the canonical-incident
			// entitlement gate through its locking form, whose FOR UPDATE is an
			// UPDATE-class privilege on both tables. Granting that would let the
			// role handling third-party provider payloads rewrite global feature
			// enablement and tenant overrides -- the exact property the split
			// exists to protect. The call site moved to the non-locking gate
			// instead (scheduledsync.CanonicalIncidentDecision); the manifest did
			// not move. Domain-side gates read entitlement without locking; only
			// the coordinator's materializer takes FOR UPDATE.
			{"feature_flags", false, false, false},
			{"org_feature_overrides", false, false, false},
			{"org_licenses", false, false, false},
			{"provider_rate_limit_observations", true, true, true},
			{"report_runs", false, true, false},
			{"saved_reports", false, true, false},
			// SELECT-only: CHAOS-4175 family 3's DispatchGuard total-cap read.
			// See the dual-grant table doc comment above this function.
			{"tier_limits", false, false, false},
			{"webhook_deliveries", false, false, false},
			{"worker_job_runs", true, true, false},
			// Durable organization/fleet concurrency leases are domain-owned. The
			// lease row contains policy identity and expiry only; queue and
			// coordinator roles must not reach it.
			{"worker_concurrency_leases", true, true, true},
			// Expiring process liveness is domain-owned. The operator reads only
			// bounded worker-instance counts through its domain pool.
			{"worker_instances", true, true, true},
			// CHAOS-5437: go-worker-migrate stamps the applied posture-manifest
			// digest here (internal/storage/river/migrate.go); every go-*
			// runtime binary reads it back at startup
			// (CheckPostureManifestLockstep) to refuse readiness if a newer
			// manifest has already been migrated than the one this binary
			// declares. SELECT-only -- the domain role never writes this table,
			// only go-worker-migrate's own admin/migration identity does.
			{"worker_posture_manifest_applied", false, false, false},
		},
		ColumnScoped: []ColumnPrivilege{
			{"integration_credentials", "is_active", "UPDATE"},
			{"integration_credentials", "updated_at", "UPDATE"},
			// CHAOS-11881: finalize stamps a credential connected after a run with a successful unit.
			{"integration_credentials", "last_test_at", "UPDATE"},
			{"integration_credentials", "last_test_success", "UPDATE"},
			{"integration_credentials", "last_test_error", "UPDATE"},
			{"worker_job_completion_fences", "completion_key", "SELECT"},
			{"worker_job_completion_fences", "completion_key", "INSERT"},
			// CHAOS-12888: the External Push expiry sweeper (jobs/pushexpiry
			// pageSQL) reads these six columns and no other. Column-scoped on
			// purpose: name, token_hash and token_prefix stay unreadable.
			{"external_ingest_tokens", "id", "SELECT"},
			{"external_ingest_tokens", "org_id", "SELECT"},
			{"external_ingest_tokens", "source_id", "SELECT"},
			{"external_ingest_tokens", "scopes", "SELECT"},
			{"external_ingest_tokens", "expires_at", "SELECT"},
			{"external_ingest_tokens", "revoked_at", "SELECT"},
			// The columns llmbudget.PgStore.Settle writes, and no other.
			{"byo_llm_budget_reservations", "status", "UPDATE"},
			{"byo_llm_budget_reservations", "input_tokens", "UPDATE"},
			{"byo_llm_budget_reservations", "output_tokens", "UPDATE"},
			{"byo_llm_budget_reservations", "cached_input_tokens", "UPDATE"},
			{"byo_llm_budget_reservations", "actual_micro_usd", "UPDATE"},
			{"byo_llm_budget_reservations", "reconciled_at", "UPDATE"},
			// The heartbeat's COUNT(*) and the billing owner lookup's id, email and full_name: password_hash and
			// token_version stay unreadable.
			{"users", "id", "SELECT"},
			{"users", "email", "SELECT"},
			{"users", "full_name", "SELECT"},
			// The billing owner lookup's join key, org and role filters and ordering column.
			{"memberships", "user_id", "SELECT"},
			{"memberships", "org_id", "SELECT"},
			{"memberships", "role", "SELECT"},
			{"memberships", "created_at", "SELECT"},
			// The post_sync fan-out's outcome stamp on its ledger row
			// (syncdispatchruntime recordPostSyncOutcome), and no other ledger column.
			{"sync_run_post_dispatches", "post_sync_outcome", "UPDATE"},
			{"sync_run_post_dispatches", "post_sync_committed_at", "UPDATE"},
			// stampCanonicalSyncConfig (native_finalize_sync_run.go) writes these four
			// columns and no other.
			{"sync_configurations", "last_sync_at", "UPDATE"},
			{"sync_configurations", "last_sync_success", "UPDATE"},
			{"sync_configurations", "last_sync_error", "UPDATE"},
			{"sync_configurations", "last_sync_stats", "UPDATE"},
			// The compute-input checkpoint (CHAOS-4209): finalize's INSERT ... ON CONFLICT ON
			// CONSTRAINT uq_sync_compute_checkpoint_unit_type DO NOTHING names these columns.
			// Column-scoped and no SELECT (CHAOS-4215): nothing on this role reads a
			// checkpoint, and completed_at and error stay unwritable.
			{"sync_compute_checkpoints", "id", "INSERT"},
			{"sync_compute_checkpoints", "org_id", "INSERT"},
			{"sync_compute_checkpoints", "sync_run_id", "INSERT"},
			{"sync_compute_checkpoints", "sync_run_unit_id", "INSERT"},
			{"sync_compute_checkpoints", "source_id", "INSERT"},
			{"sync_compute_checkpoints", "provider", "INSERT"},
			{"sync_compute_checkpoints", "dataset_key", "INSERT"},
			{"sync_compute_checkpoints", "compute_type", "INSERT"},
			{"sync_compute_checkpoints", "status", "INSERT"},
			{"sync_compute_checkpoints", "window_start", "INSERT"},
			{"sync_compute_checkpoints", "window_end", "INSERT"},
			{"sync_compute_checkpoints", "checkpointed_at", "INSERT"},
			{"sync_compute_checkpoints", "metadata", "INSERT"},
			{"sync_compute_checkpoints", "created_at", "INSERT"},
			{"sync_compute_checkpoints", "updated_at", "INSERT"},
		},
		// The heavy worker reads an org's categorization opt-in (pgmigrate 0156)
		// and an opted-in org's categorize configuration and budget limit
		// (pgmigrate 0158) through these definer functions: settings also holds
		// the orgs' encrypted provider keys, so the role gets nothing on that table.
		RequiredFunctions: []string{"categorize_byo_opted_in(text)", "categorize_byo_settings(text)"},
	}
}

// coordinatorPosture is the coordinator runtime role's declared manifest
// under the Option B two-role split, per the role-partition manifest
// (removed in e23ede618; see git history at eda2d6b91) — the
// same sole authority domainPosture defers to.
//
//   - internal_service_credentials (retired: RetiredTables), worker_operator_audits,
//     worker_job_routes: coordinator-exclusive, verified confidence (workerctl
//     and/or reconciler call sites, no domain-hot-path site for any of them).
//
//   - sync_run_reference_discoveries, sync_run_post_dispatches: NO LONGER
//     coordinator-exclusive as of CHAOS-4209. The claim above once covered them
//     on the strength of "no domain-hot-path site", which was true when it was
//     written and stopped being true when CHAOS-4175's native ports landed on
//     pools.Domain. The flags on THIS side are unchanged — the coordinator's
//     reconciler/materializer posture is exactly what it was — and the domain
//     side declares its own in domainPosture. A statement-executing test, not a
//     reading of call sites, is what now holds each side honest:
//     coordinator_statement_privileges_integration_test.go for this role and
//     internal/syncdispatchruntime/domain_role_statement_privileges_integration_test.go
//     for the domain role.
//
//   - scheduled_jobs, scheduled_sync_occurrences, fixed_schedule_occurrences:
//     coordinator-exclusive but manifest confidence is "unverified-shape" —
//     the grant-deriver tool cannot trace reachability through a
//     closure-typed struct field here. Flags below are independently derived
//     by hand, not carried over blind: confirmed via
//     internal/scheduler/fixed/organizations.go (SELECT-only shape reasoning
//     applied to the same package) and by reading
//     internal/scheduler/sync/transaction.go's `FOR UPDATE OF config, job
//     SKIP LOCKED` (which requires UPDATE on scheduled_jobs for the locking
//     clause, matching the {false, true} already used pre-split) and
//     internal/scheduler/fixed/*.go's genuine INSERT+UPDATE occurrence
//     writers for the other two.
//
//   - sync_dispatch_outbox, sync_run_units, sync_runs,
//     sync_dispatch_transport_routes, worker_job_runs, organizations: the
//     coordinator side of the six dual-grant tables also declared in
//     domainPosture — see that function's doc comment.
//
//   - sync_configurations (SEVENTH dual-grant, coordinator: SELECT, UPDATE):
//     internal/scheduler/sync/transaction.go's schedulerHandoffCandidatesSQL
//     locks it via `FOR UPDATE OF config, job SKIP LOCKED` (config =
//     public.sync_configurations), which requires UPDATE. Found via the same
//     closure-typed-struct-field blind spot the manifest documents for
//     scheduled_jobs; confirmed and signed off, manifest updated to make it a
//     dual-grant row (was domain-only SELECT). Domain side stays SELECT-only
//     (native_post_sync.go:263, no lock).
//
//   - worker_job_outbox (coordinator: SELECT, UPDATE): internal/jobroute/
//     control.go:197 runs `LOCK TABLE public.worker_job_outbox IN SHARE ROW
//     EXCLUSIVE MODE` (needs UPDATE, confirmed empirically) inside Rollback
//     only — ApplyCheckedIn touches worker_job_routes and nothing else —
//     reached by `dho workers` and dev-health-reconciler, both of which
//     now run their jobroute controller on the coordinator pool. The table is a
//     THREE-role table: domain SELECT+INSERT (outbox producer), queue
//     SELECT+UPDATE+DELETE (dispatch drain), coordinator SELECT+UPDATE (this
//     lock). The coordinator grant IS emitted by migrate.go —
//     coordinatorGrantStatements derives it from CoordinatorPosture(), so this
//     declaration is the single source for both the GRANT and the readiness
//     check. Only the role's credential and DSN remain environment
//     provisioning. CHAOS-3113 (the 42501 this closes: the domain role cannot
//     hold this lock, and separately has no grant at all on worker_job_routes)
//     is proven by coordinator_statement_privileges_integration_test.go, which
//     executes the real statements as both roles.
//
//   - worker_job_delivery_abandonments (coordinator: SELECT): scheduled-report
//     replay reads the minimal terminal-delivery fact after queue-side outbox
//     retention deletes the full dead row. The queue role owns INSERT; the
//     coordinator never mutates this write-once evidence.
//
//   - remaining_metric_runs, remaining_metric_partitions,
//     work_graph_execution_requests, daily_metrics_runs (coordinator: SELECT,
//     INSERT) and the
//     INSERT half of worker_job_outbox, plus the ColumnScoped
//     worker_job_completion_fences pair: CHAOS-3114's second half. The
//     fixed-schedule engine (internal/scheduler/fixed) now runs on the
//     coordinator pool, and Engine.runOccurrence commits its whole statement
//     set in ONE transaction — the occurrence claim together with the domain
//     rows its producers materialize. The flags are the transitive statement
//     trace of runOccurrence, not the domain role's flags copied across:
//
//     fixed_schedule_occurrences  SELECT+INSERT+UPDATE  ledger.go Claim's
//     `SELECT ... FOR UPDATE` needs UPDATE to take the lock; Complete UPDATEs.
//     organizations               SELECT                organizations.go.
//     remaining_metric_runs       SELECT+INSERT         remaining/postgres.go
//     StartRunTx inserts; loadStartedRun re-reads on replay. NO UPDATE: every
//     status transition is handler-side, on the domain role.
//     remaining_metric_partitions SELECT+INSERT         same StartRunTx, plus
//     verifyStartedPartitions' replay read. NO UPDATE, same reason.
//     work_graph_execution_requests SELECT+INSERT       workgraph/publisher.go
//     WriteTx inserts and re-reads. NO UPDATE: Claim/transition are handler-side.
//     work_graph_execution_ledger is NOT reachable from runOccurrence at all —
//     WriteTx never touches it — so it is deliberately absent here.
//     worker_job_outbox           +INSERT               joboutbox/producer.go
//     publish, reached from every producer's handoff. UPDATE was already
//     required by the jobroute LOCK above; INSERT is the new half.
//     worker_job_completion_fences completion_key SELECT+INSERT (ColumnScoped)
//     joboutbox.MarkCompletionTx, reached transitively from StartRunTx and
//     WriteTx on their already-succeeded replay arms. SELECT is required as
//     well as INSERT, and not because anything reads the row: `INSERT ... ON
//     CONFLICT (completion_key) DO NOTHING` names an arbiter, and PostgreSQL
//     refuses the statement with 42501 when only INSERT (completion_key) is
//     held — verified empirically against a live server, both directions. The
//     grant stays column-scoped for exactly the reason it is on the domain
//     side: completed_at is server-owned and a table-wide grant would let the
//     coordinator forge a fence retention never reaps.
//     daily_metrics_runs         SELECT+INSERT         daily/postgres.go
//     StartScheduledFanoutRunTx inserts one durable per-organization run and
//     verifyScheduledFanoutRun re-reads it on replay. It deliberately does not
//     touch daily_metrics_partitions: ClickHouse discovery and partition
//     materialization execute later in the heavy domain worker.
//
//     Widening the COORDINATOR rather than the domain role is the deliberate
//     choice. The property the partition protects is that provider-sync
//     workers — the code that handles third-party payloads, and the code that
//     runs as the DOMAIN login — cannot reach control-plane tables (routes,
//     credentials, audits, schedule markers). Adding domain-side tables to the
//     coordinator does not weaken that; adding fixed_schedule_occurrences to
//     the domain role would destroy it. The coordinator login is used only by
//     the scheduler, the reconciler, and workerctl. Celery Beat, which this
//     replaces, already spans both table sets under ONE identity.
//
//   - feature_flags and org_feature_overrides require UPDATE solely for the
//     native scheduled planner's `FOR UPDATE` entitlement locks. No statement
//     mutates their columns. integrations/sources/datasets/watermarks,
//     tier_limits, and the safe metadata columns of integration_credentials
//     are its SELECT-only plan-time inputs; the encrypted credential column is
//     deliberately absent. PagerDuty source/dataset INSERT+UPDATE happens on
//     the domain transaction so unit foreign keys never depend on uncommitted
//     coordinator rows.
//     job_runs and sync_run_reference_discoveries are coordinator ledger
//     INSERTs after the domain graph commit. Both are dual-grant since
//     CHAOS-4209: the domain worker terminalizes those same ledgers when a sync
//     run finishes, so it holds UPDATE (job_runs) and INSERT+UPDATE
//     (sync_run_reference_discoveries) on its own side. It holds no INSERT on
//     job_runs — opening a job run stays the coordinator's alone.
//
//   - organizations requires UPDATE only for the native scheduled planner's
//     FOR KEY SHARE existence lock. org_licenses and dev_conversations remain
//     SELECT-only coordinator inputs. The domain retention handler separately
//     owns the conversation row-lock, tombstone insert, and delete privileges.
func coordinatorPosture() RolePosture {
	return RolePosture{
		RequiredTables: []TablePrivilege{
			{"internal_service_credentials", false, true, false},
			{"worker_operator_audits", true, true, false},
			{"sync_run_reference_discoveries", true, false, false},
			{"sync_run_post_dispatches", false, false, false},
			{"worker_job_routes", false, true, false},
			// scheduled_jobs gains INSERT (CHAOS-6695): the scheduler mints a
			// webhook delivery's occurrence through synchandoff.Mint, which
			// creates the config's sync marker job when it has none.
			{"scheduled_jobs", true, true, false},
			{"scheduled_sync_occurrences", true, true, false},
			// sync_manual_triggers: the materializer reads it, joined by
			// occurrence_id, for a manual/backfill occurrence's mode and
			// selector (loadMaterializationPlan). INSERT as of CHAOS-6695: the
			// scheduler writes a webhook delivery's trigger payload through
			// synchandoff.Mint. No UPDATE or DELETE.
			{"sync_manual_triggers", true, false, false},
			// backfill_jobs (CHAOS-2275): INSERT only. The scheduler records the
			// history row of a configuration's initial backfill in the transaction
			// that mints its occurrence. No UPDATE (the domain worker terminalizes
			// the row) and no DELETE; the domain role still never creates one.
			{"backfill_jobs", true, false, false},
			// webhook_sync_requests (CHAOS-6695): the scheduler claims a
			// webhook worker's request (FOR UPDATE SKIP LOCKED), records a
			// failed attempt or a refusal (UPDATE), and deletes it in the
			// transaction that mints its occurrence (DELETE). No INSERT: the
			// domain-role webhook worker is the only writer of new rows.
			{"webhook_sync_requests", false, true, true},
			{"fixed_schedule_occurrences", true, true, false},
			// The fixed-schedule report producer (internal/scheduler/fixed/reports.go)
			// runs entirely on the coordinator pool, so every table its SQL touches
			// belongs in THIS manifest even when the domain role also declares it.
			// Dual declaration is not a leak -- see CheckRolePosture's note on tables
			// legitimately required by more than one role.
			//
			// saved_reports needs UPDATE, not merely SELECT: dueScheduledReportsSQL
			// ends in `FOR UPDATE OF job, report SKIP LOCKED`, and `report` is the
			// saved_reports alias. PostgreSQL requires the UPDATE privilege to take a
			// FOR UPDATE row lock, exactly as scheduled_jobs above already reflects for
			// the `job` alias in that same clause. A SELECT-only grant here would pass
			// every DML-verb reading of the query and still fail at runtime.
			{"saved_reports", false, true, false},
			// scheduled_report_occurrences: INSERT (insertScheduledReportOccurrenceSQL),
			// UPDATE (linkScheduledReportOccurrenceRunSQL), and an unqualified
			// FOR UPDATE in selectScheduledReportOccurrenceSQL.
			{"scheduled_report_occurrences", true, true, false},
			// report_runs: INSERT (insertScheduledReportRunSQL) plus the SELECT in
			// replayedReportRunSQL. The producer never updates a run row; the report
			// worker does that on the domain pool, which declares UPDATE separately.
			{"report_runs", true, false, false},
			// syncreconciler.Materializer.Step executes coordinator-pool INSERTs at
			// internal/syncreconciler/materializer.go:125,
			// internal/syncreconciler/materializer.go:235,
			// internal/syncreconciler/materializer.go:345, and
			// internal/syncreconciler/materializer.go:450. The first three also use
			// ON CONFLICT DO UPDATE.
			{"sync_dispatch_outbox", true, true, false},
			{"sync_run_units", false, false, false},
			{"sync_runs", false, true, false},
			{"sync_dispatch_transport_routes", false, true, false},
			{"worker_job_runs", false, true, false},
			{"organizations", false, true, false},
			{"feature_flags", false, true, false},
			{"org_feature_overrides", false, true, false},
			{"org_licenses", false, false, false},
			{"dev_conversations", false, false, false},
			{"sync_configurations", false, true, false},
			{"integrations", false, false, false},
			{"integration_sources", false, false, false},
			{"integration_datasets", false, false, false},
			{"sync_watermarks", false, false, false},
			{"tier_limits", false, false, false},
			{"job_runs", true, false, false},
			{"worker_job_outbox", true, true, false},
			{"worker_job_delivery_abandonments", false, false, false},
			{"remaining_metric_runs", true, false, false},
			{"remaining_metric_partitions", true, false, false},
			{"daily_metrics_runs", true, false, false},
			// CHAOS-5459 repair verbs (internal/jobs/repair), run by workerctl on
			// this operator role. The *_repairs audit tables are INSERT-only: a
			// repair is appended, never rewritten. daily_metrics_partitions is
			// read for the claim-liveness check. The three ledger/request tables
			// below are column-scoped (see ColumnScoped) because a relation
			// cannot be both table-wide and column-scoped.
			{"work_graph_execution_repairs", true, false, false},
			{"metric_compatibility_execution_repairs", true, false, false},
			{"daily_metrics_partitions", false, false, false},
		},
		ColumnScoped: []ColumnPrivilege{
			// CHAOS-5459 repair verbs. work_graph_execution_requests keeps the
			// SELECT+INSERT the publisher already had (every column, unchanged in
			// effect) and gains UPDATE on exactly the two columns the repair sets.
			// The ledger and metric execution tables get SELECT on only the
			// columns the repair reads and UPDATE on only the columns it sets. The
			// FOR UPDATE row locks need UPDATE on at least one column per table.
			{"work_graph_execution_requests", "id", "SELECT"},
			{"work_graph_execution_requests", "id", "INSERT"},
			{"work_graph_execution_requests", "org_id", "SELECT"},
			{"work_graph_execution_requests", "org_id", "INSERT"},
			{"work_graph_execution_requests", "kind", "SELECT"},
			{"work_graph_execution_requests", "kind", "INSERT"},
			{"work_graph_execution_requests", "scope", "SELECT"},
			{"work_graph_execution_requests", "scope", "INSERT"},
			{"work_graph_execution_requests", "model_ref", "SELECT"},
			{"work_graph_execution_requests", "model_ref", "INSERT"},
			{"work_graph_execution_requests", "prompt_ref", "SELECT"},
			{"work_graph_execution_requests", "prompt_ref", "INSERT"},
			{"work_graph_execution_requests", "llm_concurrency", "SELECT"},
			{"work_graph_execution_requests", "llm_concurrency", "INSERT"},
			{"work_graph_execution_requests", "spend_limit_microunits", "SELECT"},
			{"work_graph_execution_requests", "spend_limit_microunits", "INSERT"},
			{"work_graph_execution_requests", "correlation_id", "SELECT"},
			{"work_graph_execution_requests", "correlation_id", "INSERT"},
			{"work_graph_execution_requests", "idempotency_key", "SELECT"},
			{"work_graph_execution_requests", "idempotency_key", "INSERT"},
			{"work_graph_execution_requests", "state", "SELECT"},
			{"work_graph_execution_requests", "state", "INSERT"},
			{"work_graph_execution_requests", "claim_token", "SELECT"},
			{"work_graph_execution_requests", "claim_token", "INSERT"},
			{"work_graph_execution_requests", "lease_expires_at", "SELECT"},
			{"work_graph_execution_requests", "lease_expires_at", "INSERT"},
			{"work_graph_execution_requests", "attempt_count", "SELECT"},
			{"work_graph_execution_requests", "attempt_count", "INSERT"},
			{"work_graph_execution_requests", "created_at", "SELECT"},
			{"work_graph_execution_requests", "created_at", "INSERT"},
			{"work_graph_execution_requests", "updated_at", "SELECT"},
			{"work_graph_execution_requests", "updated_at", "INSERT"},
			{"work_graph_execution_requests", "state", "UPDATE"},
			{"work_graph_execution_requests", "updated_at", "UPDATE"},
			{"work_graph_execution_ledger", "request_id", "SELECT"},
			{"work_graph_execution_ledger", "state", "SELECT"},
			{"work_graph_execution_ledger", "attempt_count", "SELECT"},
			{"work_graph_execution_ledger", "state", "UPDATE"},
			{"work_graph_execution_ledger", "output_evidence", "UPDATE"},
			{"work_graph_execution_ledger", "failure_detail", "UPDATE"},
			{"work_graph_execution_ledger", "completed_at", "UPDATE"},
			{"metric_compatibility_executions", "id", "SELECT"},
			{"metric_compatibility_executions", "worker_kind", "SELECT"},
			{"metric_compatibility_executions", "operation", "SELECT"},
			{"metric_compatibility_executions", "run_id", "SELECT"},
			{"metric_compatibility_executions", "partition_id", "SELECT"},
			{"metric_compatibility_executions", "claim_token", "SELECT"},
			{"metric_compatibility_executions", "state", "SELECT"},
			{"metric_compatibility_executions", "attempt_count", "SELECT"},
			{"metric_compatibility_executions", "state", "UPDATE"},
			{"metric_compatibility_executions", "output_evidence", "UPDATE"},
			{"metric_compatibility_executions", "completed_at", "UPDATE"},
			{"metric_compatibility_executions", "last_attempt_at", "UPDATE"},
			{"integration_credentials", "id", "SELECT"},
			{"integration_credentials", "org_id", "SELECT"},
			{"integration_credentials", "provider", "SELECT"},
			{"integration_credentials", "is_active", "SELECT"},
			{"integration_credentials", "config", "SELECT"},
			{"worker_job_completion_fences", "completion_key", "SELECT"},
			{"worker_job_completion_fences", "completion_key", "INSERT"},
		},
		RequiredSequences: []string{"worker_operator_audits_id_seq"},
		// No coordinator code reads internal_service_credentials any more (its
		// svc_worker_ bearer check is gone, CHAOS-10044); the table is dropped
		// in a later migration.
		RetiredTables: []string{"internal_service_credentials"},
	}
}

// queuePosture is the queue-control runtime role's declared manifest,
// matching exactly the GRANT statements internal/storage/river/migrate.go's
// runtimeGrantStatements issues for the queue role. Unlike domainPosture and
// coordinatorPosture, this is NOT what queueAuthorizationQuery
// (queue_authorization.go) asserts at readiness -- that query remains its
// own hand-written, current_user-bound boolean, unchanged by this addition.
// This declaration exists solely so an admin connection (one that is not,
// and cannot be, authenticated as the queue role -- see
// internal/rivermigrate/posture_gate.go) can still name a missing
// (table, privilege) pair via DiagnoseRolePosture, the same way domain and
// coordinator gaps are named. CHAOS-4261 added this after a coarse
// nonzero-grant-count check let a single stray or leftover grant read as
// "queue posture complete" even with most of the real required tables
// missing.
//
// Every entry here also appears in queueAuthorizationQuery's exclusion list
// (that query treats any OTHER public relation as forbidden for this role),
// so the two cannot drift into a "granted but not required" state without
// TestQueuePostureMatchesTheGrantsItIsPairedWith noticing.
func queuePosture() RolePosture {
	return RolePosture{
		RequiredTables: []TablePrivilege{
			{"worker_job_outbox", false, true, true},
			{"worker_job_delivery_abandonments", true, false, false},
			{"worker_job_completion_fences", false, true, true},
			{"sync_dispatch_outbox", false, true, false},
			{"sync_dispatch_transport_routes", false, false, false},
			{"sync_runs", false, false, false},
			{"sync_run_units", false, false, false},
			{"daily_metrics_runs", false, false, false},
			{"daily_metrics_partitions", false, false, false},
			{"work_graph_execution_requests", false, false, false},
		},
	}
}

// QueuePosture exposes queuePosture for callers outside this package (the
// executed-proof posture gate in internal/rivermigrate), the same
// way DomainPosture/CoordinatorPosture do.
func QueuePosture() RolePosture {
	return queuePosture()
}

// CoordinatorPosture exposes the coordinator role's declared manifest so that
// the one-shot migration command can derive the coordinator's GRANT statements
// from the SAME declaration CheckCoordinatorAuthorization asserts against.
//
// It exists because internal/storage/river cannot import this package (this
// package's own tests import it, so the reverse production import would be an
// import cycle), and the alternative — a second hand-maintained table list
// living in the migration code — is exactly the drift that let the domain
// role's grants and its readiness assertion disagree before
// domain_grant_reconciliation_integration_test.go was written. One list, read
// by both sides.
func CoordinatorPosture() RolePosture {
	return coordinatorPosture()
}

// DomainPosture is the domain-role counterpart of CoordinatorPosture, for the
// same reason: out-of-package readers need the declared manifest itself, not a
// restatement of it.
//
// It replaces an earlier shim that handed out the verbatim SQL text of the
// readiness query so a regex-based static analyser (internal/domaingrants,
// since removed) could pull the required_table_privileges VALUES rows back out
// of it. Phase 2 parameterized
// that query over posture data bound through unnest, so the table list is no
// longer in the SQL at all and there is nothing left to parse — the data is
// the artefact now, and reading it directly removes a whole class of
// extraction drift.
func DomainPosture() RolePosture {
	return domainPosture()
}

// CheckRolePosture is a read-only readiness check proving the active login
// holds exactly the declared posture: no more, no less, by any route
// (direct grant, PUBLIC, role membership, column-level, table-level, with
// or without grant option, or ownership). It never exposes catalog or
// driver details that could contain connection material.
//
// In a deployment with more than one runtime role, the cross-role
// attribution property — this role does not hold the OTHER role's exclusive
// privileges — is NOT proven by any single call to this function. It is
// proven by the UNION of calling it once per role, each against that role's
// own posture: rolePostureQuery's "everything outside my own manifest is
// illegal for me to hold" catch-all only ever inspects the CALLING role's
// privileges, so checking role A only ever proves role A is clean, never
// that role B is. A privilege wrongly granted to role B instead of role A is
// caught exclusively by role B's own readiness check finding an
// undeclared, unshared table in its grant set — role A's check has no way
// to see it. The runtime story this depends on: every role's own workers
// gate their own readiness on their own posture at startup (domain workers
// call CheckDomainAuthorization, coordinator workers call the coordinator's
// equivalent), so the full property holds across the deployment as a whole,
// not within any one process. A table legitimately required by more than
// one role (a multi-table transaction that must co-reside — see
// internal/syncreconciler/materializer.go for the concrete case driving
// this) is not a leak: it is simply declared in each such role's own
// RequiredTables/ColumnScoped, and each role's own check passes because the
// table is, correctly, in its own manifest.
func CheckRolePosture(ctx context.Context, pool *pgxpool.Pool, expectedRole, riverSchema string, posture RolePosture) error {
	authorized, err := anyPostureAuthorized(posture, func(candidate RolePosture) (bool, error) {
		return answerRolePosture(ctx, pool, expectedRole, riverSchema, candidate)
	})
	switch {
	case err != nil:
		return err
	case !authorized:
		// The query ran and answered "no" for every manifest: this role's own grants do not
		// match its declared posture. A completely different incident from
		// the case above, and a role name is a checked-in runtime identifier
		// (config, not connection material), so it is always safe to log.
		return fmt.Errorf("%w: %w for role %q: %s", ErrUnavailable, ErrPostureRefused, expectedRole,
			firstPostureMismatch(ctx, pool, expectedRole, posture))
	default:
		return nil
	}
}

// anyPostureAuthorized asks answer about the posture, then about each AlsoAccepted manifest, and stops at the first yes.
// An error from any manifest is returned at once: only a no from every manifest is a refusal.
func anyPostureAuthorized(posture RolePosture, answer func(RolePosture) (bool, error)) (bool, error) {
	authorized, err := answer(posture)
	if err != nil || authorized {
		return authorized, err
	}
	for _, other := range posture.AlsoAccepted {
		authorized, err := answer(other)
		if err != nil {
			return false, err
		}
		if authorized {
			return true, nil
		}
	}
	return false, nil
}

// answerRolePosture is the readiness query against exactly one manifest; AlsoAccepted is not read. A nil error with false
// is the query's definitive no.
func answerRolePosture(ctx context.Context, pool *pgxpool.Pool, expectedRole, riverSchema string, posture RolePosture) (bool, error) {
	if pool == nil || !validRuntimeIdentifier(expectedRole) || !validRuntimeIdentifier(riverSchema) {
		return false, ErrUnavailable
	}
	args, err := rolePostureArgs(expectedRole, riverSchema, posture)
	if err != nil {
		return false, err
	}
	authorized, err := queryPostureAnswer(ctx, pool, rolePostureStatementTimeout, rolePostureQuery, args...)
	if err != nil {
		// The query never produced an answer at all: connection refused, auth
		// failure, context deadline, a driver-level fault. Both ErrUnavailable
		// and the driver error itself are %w-wrapped (Go's multi-%w support),
		// so a caller can errors.Is/errors.As all the way to the concrete
		// driver error -- never the DSN this pool was built from (Config.URI
		// is deliberately excluded from every error path in this package) --
		// while staying readiness-compatible via errors.Is(err, ErrUnavailable)
		// and distinguishable from ErrPostureRefused.
		return false, fmt.Errorf("%w: querying role posture: %w", ErrUnavailable, err)
	}
	return authorized, nil
}

// rolePostureArgs builds rolePostureQuery's parameters ($1..$14) from a role's
// declared posture, refusing an internally inconsistent one. It is separate
// from CheckRolePosture so the differential oracle for the query runs the
// production argument construction, not a copy of it.
func rolePostureArgs(expectedRole, riverSchema string, posture RolePosture) ([]any, error) {
	tableNames := make([]string, len(posture.RequiredTables))
	allowInserts := make([]bool, len(posture.RequiredTables))
	allowUpdates := make([]bool, len(posture.RequiredTables))
	allowDeletes := make([]bool, len(posture.RequiredTables))
	for i, table := range posture.RequiredTables {
		tableNames[i] = table.TableName
		allowInserts[i] = table.AllowInsert
		allowUpdates[i] = table.AllowUpdate
		allowDeletes[i] = table.AllowDelete
	}
	columnTables := make([]string, len(posture.ColumnScoped))
	columnNames := make([]string, len(posture.ColumnScoped))
	columnPrivileges := make([]string, len(posture.ColumnScoped))
	for i, column := range posture.ColumnScoped {
		columnTables[i] = column.TableName
		columnNames[i] = column.ColumnName
		columnPrivileges[i] = column.Privilege
	}
	// unnest() does not error on mismatched array-parameter lengths — it
	// silently NULL-pads the shorter ones (confirmed empirically against a
	// live server: unnest(ARRAY['a','b','c'], ARRAY[true,false]) produces a
	// third row with a NULL flag, not an error). has_table_privilege(...) <>
	// NULL is NULL, not true or false, so a construction bug that produced
	// unequal-length parallel arrays here would not raise an error either —
	// it would either read as a mystery 42501-shaped readiness failure or,
	// worse, let a required row's flag silently read NULL. These lengths
	// cannot actually differ from the loop immediately above (each quadruple
	// is built from one shared source slice — allow_delete joined allow_insert
	// and allow_update in that same loop, not as a bolted-on parallel array),
	// so this can never fire today; it exists so a future refactor of that
	// construction fails loudly here instead of silently at the SQL layer if
	// it ever breaks that invariant. See
	// TestCheckRolePostureRejectsRaggedParallelArrays.
	if err := validateParallelArrayLengths(
		"required table privileges", len(tableNames), len(allowInserts), len(allowUpdates), len(allowDeletes),
	); err != nil {
		return nil, err
	}
	requiredFunctions := append([]string{}, posture.RequiredFunctions...)
	for _, signature := range requiredFunctions {
		if !validFunctionSignature(signature) {
			return nil, fmt.Errorf("postgres: required function %q is not a name(argument types) signature", signature)
		}
	}
	if err := validateParallelArrayLengths(
		"column-scoped privileges", len(columnTables), len(columnNames), len(columnPrivileges),
	); err != nil {
		return nil, err
	}
	retired, err := retiredTableFlags(posture)
	if err != nil {
		return nil, err
	}
	retiredColumns, err := retiredColumnFlags(posture)
	if err != nil {
		return nil, err
	}
	retiredUpdates, err := retiredTableUpdateFlags(posture)
	if err != nil {
		return nil, err
	}
	return []any{
		expectedRole, riverSchema,
		tableNames, allowInserts, allowUpdates,
		columnTables, columnNames, columnPrivileges,
		allowDeletes, posture.RequiredSequences,
		requiredFunctions, retired, retiredColumns, retiredUpdates,
	}, nil
}

// retiredColumnFlags is $13: one flag per ColumnScoped entry, true for an
// entry RetiredColumns names. A retired entry must be exactly one ColumnScoped
// entry.
func retiredColumnFlags(posture RolePosture) ([]bool, error) {
	flags := make([]bool, len(posture.ColumnScoped))
	seen := make(map[ColumnPrivilege]bool, len(posture.RetiredColumns))
	for _, retired := range posture.RetiredColumns {
		if seen[retired] {
			return nil, fmt.Errorf("postgres: retired column privilege %s.%s %s is named twice", retired.TableName, retired.ColumnName, retired.Privilege)
		}
		seen[retired] = true
		matches := 0
		for i, column := range posture.ColumnScoped {
			if column == retired {
				flags[i] = true
				matches++
			}
		}
		if matches != 1 {
			return nil, fmt.Errorf("postgres: retired column privilege %s.%s %s is %d ColumnScoped entries, want exactly 1",
				retired.TableName, retired.ColumnName, retired.Privilege, matches)
		}
	}
	return flags, nil
}

// retiredTableFlags is $12: one flag per RequiredTables entry, true for a
// table RetiredTables names. A retired name must be exactly one RequiredTables
// entry and no column-scoped table: the retired rule judges table-wide flags
// only.
func retiredTableFlags(posture RolePosture) ([]bool, error) {
	flags := make([]bool, len(posture.RequiredTables))
	seen := make(map[string]bool, len(posture.RetiredTables))
	for _, name := range posture.RetiredTables {
		if seen[name] {
			return nil, fmt.Errorf("postgres: retired table %q is named twice", name)
		}
		seen[name] = true
		matches := 0
		for i, table := range posture.RequiredTables {
			if table.TableName == name {
				flags[i] = true
				matches++
			}
		}
		if matches != 1 {
			return nil, fmt.Errorf("postgres: retired table %q is %d RequiredTables entries, want exactly 1", name, matches)
		}
		for _, column := range posture.ColumnScoped {
			if column.TableName == name {
				return nil, fmt.Errorf("postgres: retired table %q is also column-scoped", name)
			}
		}
	}
	return flags, nil
}

// retiredTableUpdateFlags is $14: one flag per RequiredTables entry, true for a table RetiredTableUpdates names. A named
// table must be exactly one RequiredTables entry that declares UPDATE (the migration grants it), is not a retired table,
// and is not column-scoped: the rule judges the table-wide UPDATE only.
func retiredTableUpdateFlags(posture RolePosture) ([]bool, error) {
	flags := make([]bool, len(posture.RequiredTables))
	seen := make(map[string]bool, len(posture.RetiredTableUpdates))
	for _, name := range posture.RetiredTableUpdates {
		if seen[name] {
			return nil, fmt.Errorf("postgres: retired table UPDATE %q is named twice", name)
		}
		seen[name] = true
		matches := 0
		for i, table := range posture.RequiredTables {
			if table.TableName != name {
				continue
			}
			matches++
			flags[i] = true
			if !table.AllowUpdate {
				return nil, fmt.Errorf("postgres: retired table UPDATE %q does not declare UPDATE", name)
			}
		}
		if matches != 1 {
			return nil, fmt.Errorf("postgres: retired table UPDATE %q is %d RequiredTables entries, want exactly 1", name, matches)
		}
		if slices.Contains(posture.RetiredTables, name) {
			return nil, fmt.Errorf("postgres: retired table UPDATE %q is also a retired table", name)
		}
		for _, column := range posture.ColumnScoped {
			if column.TableName == name {
				return nil, fmt.Errorf("postgres: retired table UPDATE %q is also column-scoped", name)
			}
		}
	}
	return flags, nil
}

var functionSignaturePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*\((?:[a-z][a-z0-9_ ]*(?:, [a-z][a-z0-9_ ]*)*)?\)$`)

// validFunctionSignature accepts a lowercase regprocedure signature such as
// "name(text)" or "name(text, uuid)".
func validFunctionSignature(signature string) bool {
	return functionSignaturePattern.MatchString(signature)
}

// rolePostureStatementTimeout is the server-side bound on one posture
// statement (CHAOS-6937). The client-side bounds (the probe's deadline, the
// cache's RunTimeout) cancel by sending a cancel request; if that never
// arrives (a pooler that drops it, a wedged client), the statement would keep
// running on a pooled server connection. Prod observed this check running up
// to 14 s. It is a variable only so a test can shorten it.
var rolePostureStatementTimeout = 10 * time.Second

// postureQuerier is the slice of pgx a posture check needs: a pool, or the
// read-only transaction runInPostureTx opens.
type postureQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// runInPostureTx runs fn inside a read-only transaction whose statement_timeout
// is set LOCAL to the given bound, so every statement fn issues (one, or a
// sequence) can neither outlive its caller on the server nor leak the setting to
// whatever else uses the pooled connection. A timeout surfaces as the driver
// error (SQLSTATE 57014), which the callers already treat as "the database never
// answered". The errors it returns for opening the transaction and setting the
// timeout are the driver's own, unwrapped.
func runInPostureTx(
	ctx context.Context, pool *pgxpool.Pool, timeout time.Duration, fn func(postureQuerier) error,
) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	// Rollback, not Commit: nothing was written, and it must succeed even if
	// ctx is already done. It is bounded on its own; pgx closes the connection
	// when it cannot finish.
	defer func() {
		rollbackCtx, cancel := detachedPostureContext(ctx, postureDiagnoseTimeout)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()
	if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout', $1, true)",
		strconv.FormatInt(timeout.Milliseconds(), 10)); err != nil {
		return err
	}
	return fn(tx)
}

// queryPostureAnswer runs one posture statement that returns a single boolean
// under runInPostureTx.
func queryPostureAnswer(
	ctx context.Context, pool *pgxpool.Pool, timeout time.Duration, query string, args ...any,
) (bool, error) {
	var answer bool
	err := runInPostureTx(ctx, pool, timeout, func(q postureQuerier) error {
		return q.QueryRow(ctx, query, args...).Scan(&answer)
	})
	if err != nil {
		return false, err
	}
	return answer, nil
}

// postureDiagnoseTimeout bounds the diagnostic pass that names the first
// mismatched privilege once rolePostureQuery has refused. The caller's own
// context may already be spent by the slow refusing query, so the pass runs
// on a detached context of its own.
const postureDiagnoseTimeout = 5 * time.Second

// postureOwnerKey carries the lifetime of the CachedPostureCheck that runs a
// posture statement (its Close cancels it).
type postureOwnerKey struct{}

func withPostureOwner(owner context.Context) context.Context {
	return context.WithValue(owner, postureOwnerKey{}, owner)
}

// detachedPostureContext is a context with its own timeout for a step that must
// outlive ctx's deadline (the rollback, the diagnostic pass after a refusal). It
// still ends when the CachedPostureCheck running the step is closed.
func detachedPostureContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	detached, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	owner, ok := ctx.Value(postureOwnerKey{}).(context.Context)
	if !ok {
		return detached, cancel
	}
	stop := context.AfterFunc(owner, cancel)
	return detached, func() {
		stop()
		cancel()
	}
}

// firstPostureMismatch names the first declared-vs-actual gap behind a
// refusal, in the redacted PostureGap.String form (checked-in table and column
// names plus SQL privilege keywords only -- safe to log and to wrap into a
// readiness error). rolePostureQuery answers one boolean, so before CHAOS-6765
// a refusal read as an unactionable "posture refused"; the operator had to run
// DiagnoseRolePosture by hand. DiagnoseRolePosture does not cover every route
// rolePostureQuery does (ownership, database-level and River-schema
// privileges), so an empty result is reported as such, never as "no problem".
func firstPostureMismatch(ctx context.Context, pool *pgxpool.Pool, expectedRole string, posture RolePosture) string {
	diagnoseCtx, cancel := detachedPostureContext(ctx, postureDiagnoseTimeout)
	defer cancel()
	if mismatch := identityMismatchForDiagnosis(ctx, pool, expectedRole); mismatch != "" {
		return mismatch
	}
	gaps, err := DiagnoseRolePosture(diagnoseCtx, pool, expectedRole, posture)
	switch {
	case err != nil:
		return "first mismatch unknown: the diagnostic pass could not run"
	case len(gaps) == 0:
		return "first mismatch not identified by the table, column and sequence diagnostics (an ownership, database-level or River-schema privilege)"
	default:
		return "first mismatch: " + gaps[0].String()
	}
}

// validateParallelArrayLengths reports a descriptive, non-ErrUnavailable
// error if the given lengths are not all equal. It is deliberately louder
// than ErrUnavailable's opaque "not ready": a length mismatch means the
// CALLER built an internally inconsistent RolePosture, which is a
// programming bug to surface and fix, not a legitimate readiness state to
// report and retry.
func validateParallelArrayLengths(context string, lengths ...int) error {
	for _, length := range lengths[1:] {
		if length != lengths[0] {
			return fmt.Errorf("postgres: %s: mismatched parallel array lengths %v", context, lengths)
		}
	}
	return nil
}

// CheckDomainAuthorization is a read-only readiness check for the semantic
// PostgreSQL pool. It binds the active login to the declared domain role and
// never exposes catalog or driver details that could contain connection
// material. It is domainPosture's manifest run through CheckRolePosture; the
// domain role is not special-cased anywhere in rolePostureQuery itself.
//
// This alone proves only that the domain role holds nothing beyond its own
// declared posture — see CheckRolePosture's doc comment for why the full
// cross-role attribution property requires every other role in the
// deployment to independently check its own posture too.
func CheckDomainAuthorization(ctx context.Context, pool *pgxpool.Pool, expectedRole, riverSchema string) error {
	return CheckRolePosture(ctx, pool, expectedRole, riverSchema, domainPosture())
}

// CheckCoordinatorAuthorization is the coordinator role's counterpart to
// CheckDomainAuthorization: a read-only readiness check binding the active
// login to the declared coordinator role and running it through
// coordinatorPosture. Coordinator-role workers (workerctl, reconciler,
// scheduler) gate their own readiness on this at startup — see
// CheckRolePosture's doc comment for why the cross-role attribution property
// depends on every role checking itself this way, not on either check alone.
func CheckCoordinatorAuthorization(ctx context.Context, pool *pgxpool.Pool, expectedRole, riverSchema string) error {
	return CheckRolePosture(ctx, pool, expectedRole, riverSchema, coordinatorPosture())
}
