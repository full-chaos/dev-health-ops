package authschema

import (
	"context"
	"fmt"
	"slices"
)

// workloadRegistryTable is the auth-schema table whose readers WorkloadReaderReads names.
const workloadRegistryTable = "workloads"

// formerWorkloadReadersQuery names each role with a DIRECT grant on the workloads table (its table ACL or a column
// ACL; aclexplode names the grantee in the ACL, so a read inherited through a membership never shows) that nothing
// else in the run rewrites: not PUBLIC, not a superuser, not the connected migration role, not a role in $7. The
// second column is whether the role is, or inherits from, an owner of the schema or of any object in it: the owner pin's
// inventory (schemaObjectOwners: relations, routines, types, collations, ... and the schema), $3-$6 as for the pin.
const formerWorkloadReadersQuery = formerWorkloadReadersHead + schemaObjectOwners + formerWorkloadReadersTail

// formerWorkloadReadersHead and formerWorkloadReadersTail are the two halves of formerWorkloadReadersQuery around the
// owner inventory (schemaObjectOwners).
const formerWorkloadReadersHead = `
	WITH registry AS (
		SELECT c.oid, c.relacl, n.oid AS nsp, n.nspowner
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')
	), grantees AS (
		SELECT a.grantee, r.nsp, r.nspowner FROM registry r CROSS JOIN LATERAL aclexplode(r.relacl) a
		UNION
		SELECT a.grantee, r.nsp, r.nspowner FROM registry r
		JOIN pg_attribute att ON att.attrelid = r.oid AND att.attnum > 0 AND NOT att.attisdropped
		CROSS JOIN LATERAL aclexplode(att.attacl) a
	)
	SELECT DISTINCT ro.rolname::text,
	       EXISTS (SELECT 1 FROM (`

const formerWorkloadReadersTail = `) owned WHERE pg_has_role(ro.oid, owned.o, 'USAGE'))
	FROM grantees g JOIN pg_roles ro ON ro.oid = g.grantee
	WHERE g.grantee <> 0
	  AND NOT ro.rolsuper
	  AND ro.rolname <> current_user
	  AND NOT (ro.rolname::text = ANY ($7::text[]))
	ORDER BY 1`

// formerReader is a role formerWorkloadReaders found. OwnerAuthority: it is, or inherits from, an owner of the schema
// or of an object in it, so it holds the owner's authority anyway and readerRevokes would refuse it.
type formerReader struct {
	Role           string
	OwnerAuthority bool
}

// formerWorkloadReaders reads, in q (the grants transaction, after the privilege writer lock), the roles that still
// hold a direct grant on the workload registry while no reader list names them: a login that left
// AUTH_SESSION_READER_ROLES and AUTH_WORKLOAD_READER_ROLES in one pass. The runtime role, every reader list, the
// function writer roles and the owner pin are rewritten elsewhere in the run, so they are left out.
func formerWorkloadReaders(ctx context.Context, q querier, options Options) ([]formerReader, error) {
	rewritten := []string{options.RuntimeRole}
	rewritten = append(rewritten, options.SessionReaderRoles...)
	rewritten = append(rewritten, options.WorkloadReaderRoles...)
	rewritten = append(rewritten, options.ProjectionReaderRoles...)
	for _, role := range []string{options.PushLifecycleWriterRole, options.RepoIdentityWriterRole, options.SchemaOwnerRole} {
		if role != "" {
			rewritten = append(rewritten, role)
		}
	}
	rows, err := q.Query(ctx, formerWorkloadReadersQuery, options.Schema, workloadRegistryTable,
		options.PushLifecycleWriterRole, PushLifecycleFunction, options.RepoIdentityWriterRole, RepoIdentityFunction, rewritten)
	if err != nil {
		return nil, fmt.Errorf("%w: reading the former workload readers: %v", ErrMigrationFailed, redactPGError(err))
	}
	defer rows.Close()
	var readers []formerReader
	for rows.Next() {
		var reader formerReader
		if err := rows.Scan(&reader.Role, &reader.OwnerAuthority); err != nil {
			return nil, fmt.Errorf("%w: reading a former workload reader: %v", ErrMigrationFailed, redactPGError(err))
		}
		readers = append(readers, reader)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: reading the former workload readers: %v", ErrMigrationFailed, redactPGError(err))
	}
	return readers, nil
}

// functionCallers are the logins the function writer pass grants USAGE on the schema to: the callers of each
// configured writer (applyFunctionWriter does nothing for a writer that is not set).
func (o Options) functionCallers() []string {
	var callers []string
	for _, w := range o.functionWriters() {
		if w.role != "" {
			callers = append(callers, w.callers...)
		}
	}
	return callers
}

// formerReaderRevokes is readerRevokes for a former workload reader. A function caller keeps plain USAGE on the
// schema, which the function writer pass grants it again: the acknowledgement never names a grant the same run gives
// back, and USAGE is never revoked in one transaction and granted in the next.
func formerReaderRevokes(ctx context.Context, conn querier, options Options, schemaID ValidatedIdentifier, reader string) ([]string, error) {
	return readerRevokes(ctx, conn, options, schemaID, reader, "former workload reader", slices.Contains(options.functionCallers(), reader))
}

// routineAndTypeGrantsQuery counts the direct ACL entries of role $2 on the routines and types of schema $1. Classification
// only: a role with any such entry holds a privilege no reader grant gives, so it is not a former workload reader. The
// narrowing snapshot (snapshotDirectGrants) and the digest do not read these. One entry the configuration explains is
// not counted: plain (not grantable) EXECUTE on a configured writer's own append function ($3, $4: its regprocedure
// text, or the empty string when the role is not a caller of that writer).
const routineAndTypeGrantsQuery = `
	SELECT (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
	        CROSS JOIN LATERAL aclexplode(p.proacl) a
	        WHERE n.nspname = $1 AND a.grantee = (SELECT oid FROM pg_roles WHERE rolname = $2)
	          AND NOT COALESCE(a.privilege_type = 'EXECUTE' AND NOT a.is_grantable
	                           AND p.oid IN (to_regprocedure(NULLIF($3, '')), to_regprocedure(NULLIF($4, ''))), false))
	     + (SELECT count(*) FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
	        CROSS JOIN LATERAL aclexplode(t.typacl) a
	        WHERE n.nspname = $1 AND a.grantee = (SELECT oid FROM pg_roles WHERE rolname = $2))`

// routineAndTypeGrants is how many direct privileges role holds on the routines (EXECUTE) and types (USAGE) of the schema,
// less a plain EXECUTE on the append function of a configured writer whose callers name role (the writer pass grants
// exactly that to its callers).
func routineAndTypeGrants(ctx context.Context, q querier, options Options, schemaID ValidatedIdentifier, role string) (int, error) {
	callerFunction := func(writer string, callers []string, function, signature string) string {
		if writer == "" || !slices.Contains(callers, role) {
			return ""
		}
		return quoteIdentifier(schemaID) + "." + function + signature
	}
	push := callerFunction(options.PushLifecycleWriterRole, options.PushLifecycleCallerRoles, PushLifecycleFunction, PushLifecycleFunctionSignature)
	repo := callerFunction(options.RepoIdentityWriterRole, options.RepoIdentityCallerRoles, RepoIdentityFunction, RepoIdentityFunctionSignature)
	var n int
	if err := q.QueryRow(ctx, routineAndTypeGrantsQuery, options.Schema, role, push, repo).Scan(&n); err != nil {
		return 0, fmt.Errorf("%w: reading the routine and type grants of a former workload reader candidate: %v", ErrMigrationFailed, redactPGError(err))
	}
	return n, nil
}

// readerShapeOutside is every record of held (a role's direct auth-schema grants) that no reader grant gives. The
// reader grants are the union of the reader manifests over both platform-role modes: USAGE on the schema and a column
// SELECT on each column of SessionReaderReadsWith(true, true). No reader grant carries a grant option, so a grantable
// record is outside too. A role with any record outside is not a former workload reader.
func readerShapeOutside(held []GrantRecord) []GrantRecord {
	var outside []GrantRecord
	for _, g := range held {
		if g.Grantable || !isReaderGrant(g) {
			outside = append(outside, g)
		}
	}
	return outside
}

func isReaderGrant(g GrantRecord) bool {
	switch g.Kind {
	case "schema":
		return g.Privilege == "USAGE"
	case "column":
		if g.Privilege != "SELECT" {
			return false
		}
		for _, read := range SessionReaderReadsWith(true, true) {
			if read.Table == g.Object && slices.Contains(read.Columns, g.Column) {
				return true
			}
		}
	}
	return false
}

// formerReaderNarrowing is every direct grant a former workload reader lost between before and after, named by the
// reader: the registry read, the session read and USAGE alike, since the revokes strip them all and each must be in
// the acknowledged digest.
func formerReaderNarrowing(reader string, before, after []GrantRecord) []GrantRecord {
	lost := narrowedGrants(before, after)
	for i := range lost {
		lost[i].Role = reader
	}
	return lost
}
