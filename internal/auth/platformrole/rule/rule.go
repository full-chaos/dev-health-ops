// Package rule is the platform role rule and switch as text and one parse,
// with no other dependency: the SQL condition that a principal holds a
// platform role now (HoldsSQL) and the platform roles switch
// (AUTH_PLATFORM_ROLES_OWNED, OwnedFromLookup). platformrole's store guards and
// platformrole.HoldsSQL / platformrole.OwnedFromLookup are these; a reader of
// the rule outside auth-service imports this package, so it links neither the
// store nor the audit writer.
package rule

import (
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// PlatformAdmin is the catalog's platform administrator role key.
const PlatformAdmin = "platform_admin"

// PlatformOwner is the catalog's platform owner role: a marker that holds no
// action, granted only by auth-migrate.
const PlatformOwner = "platform_owner"

// WriteLock is the advisory transaction lock key every writer of
// platform_role_assignments takes exclusively before it writes. A decision
// that must not interleave with a write takes it shared (SharedWriteLockSQL).
const WriteLock = "auth.platform_role_assignments:write"

// SharedWriteLockSQL takes WriteLock ($1) shared for the rest of the
// transaction.
const SharedWriteLockSQL = `SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))`

// OwnedEnv is the platform roles switch: while it is not true, public
// users.is_superuser is the platform authority.
const OwnedEnv = "AUTH_PLATFORM_ROLES_OWNED"

// OwnedFromLookup reads OwnedEnv: unset, empty or false is off, true is on
// (case and surrounding space are ignored). Any other value is not valid and
// reads as on: off would move the authority to the public users.is_superuser
// copy and widen the api role's users grants, so a garbage value fails closed.
// The process start reports it (one WARN); it never refuses.
func OwnedFromLookup(lookup secrets.LookupEnv) (on, valid bool) {
	raw, present := lookup(OwnedEnv)
	if !present {
		raw = ""
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "false":
		return false, true
	case "true":
		return true, true
	}
	return true, false
}

// ActiveRule is the current-state rule of an assignment, on the database
// clock of the statement that reads it: a user principal that is not
// disabled, and an assignment that has not expired. assignment and principal
// are the aliases of the assignment row and its principal row.
func ActiveRule(assignment, principal string) string {
	return `(` + principal + `.kind = 'user' AND ` + principal + `.disabled_at IS NULL AND (` +
		assignment + `.expires_at IS NULL OR ` + assignment + `.expires_at > statement_timestamp()))`
}

// HoldsSQL is the one SQL condition that principalExpr holds the platform role
// roleExpr now, under ActiveRule. schema is a quoted auth schema;
// principalExpr and roleExpr are SQL expressions of the caller's own
// statement. The subquery's aliases are its own, so an outer alias never
// shadows them.
func HoldsSQL(schema, principalExpr, roleExpr string) string {
	return `EXISTS (SELECT 1 FROM ` + schema + `.platform_role_assignments pra_held JOIN ` + schema +
		`.principals pra_holder ON pra_holder.id = pra_held.principal_id WHERE pra_held.principal_id = ` + principalExpr +
		` AND pra_held.role_key = ` + roleExpr + ` AND ` + ActiveRule("pra_held", "pra_holder") + `)`
}

// StoredHoldsSQL is the stored holding of the platform role roleExpr by principalExpr: an unexpired assignment, whatever
// the principal's state (platformrole.Store.HeldOn's condition). It is no authority read: go-api's admin users view
// shows it as legacy showed its stored is_superuser column; a decision reads HoldsSQL.
func StoredHoldsSQL(schema, principalExpr, roleExpr string) string {
	return `EXISTS (SELECT 1 FROM ` + schema + `.platform_role_assignments pra_stored WHERE pra_stored.principal_id = ` + principalExpr +
		` AND pra_stored.role_key = ` + roleExpr + ` AND (pra_stored.expires_at IS NULL OR pra_stored.expires_at > statement_timestamp()))`
}

// PublicActiveRule is ActiveRule for a decision input: the holder is a public.users row that is active, in place of an
// auth.principals row (D6651: public.users is the authority, auth.principals a copy). user is the alias of the
// public.users row.
func PublicActiveRule(assignment, user string) string {
	return `(` + user + `.is_active IS TRUE AND (` + assignment + `.expires_at IS NULL OR ` + assignment +
		`.expires_at > statement_timestamp()))`
}

// PublicHoldsSQL is HoldsSQL under PublicActiveRule: the same assignments table of the auth schema, joined to
// public.users.
func PublicHoldsSQL(schema, principalExpr, roleExpr string) string {
	return `EXISTS (SELECT 1 FROM ` + schema + `.platform_role_assignments pra_held JOIN public.users pra_holder ON pra_holder.id = pra_held.principal_id WHERE pra_held.principal_id = ` + principalExpr +
		` AND pra_held.role_key = ` + roleExpr + ` AND ` + PublicActiveRule("pra_held", "pra_holder") + `)`
}
