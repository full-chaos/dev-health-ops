package postgres

import "slices"

// orgAuthUpdateColumnsWhileReduced are the public.organizations columns go-api's remaining writers name once
// auth-service owns organization provisioning (CHAOS-10867): the self-service and admin profile update, the billing tier,
// the onboarding skip, the disable on delete and the state reconciler. The census of go-api's SQL on the auth tables
// (internal/cigates/membershipreads, census_ledger_test.go) lists every such statement.
var orgAuthUpdateColumnsWhileReduced = []string{"name", "description", "settings", "tier", "managed_by", "is_active",
	"onboarding_integration_skipped_at", "updated_at"}

// ReducedOrgAuthPosture is base with the write rights go-api no longer needs once auth-service provisions organizations,
// memberships and invites (CHAOS-10867): no INSERT, UPDATE or DELETE on memberships, no INSERT or UPDATE on org_invites
// (DELETE stays for the org purge), no INSERT and no table-wide UPDATE on organizations (UPDATE moves to the columns
// orgAuthUpdateColumnsWhileReduced, DELETE stays for the purge). SELECT stays table-wide. Nothing else changes.
func ReducedOrgAuthPosture(base RolePosture) RolePosture {
	out := base
	out.RequiredTables = slices.Clone(base.RequiredTables)
	out.ColumnScoped = slices.Clone(base.ColumnScoped)
	out.AlsoAccepted = nil
	for i := range out.RequiredTables {
		switch out.RequiredTables[i].TableName {
		case "memberships":
			out.RequiredTables[i] = TablePrivilege{"memberships", false, false, false}
		case "org_invites":
			out.RequiredTables[i] = TablePrivilege{"org_invites", false, false, true}
		case "organizations":
			out.RequiredTables[i] = TablePrivilege{"organizations", false, false, true}
		}
	}
	for _, column := range orgAuthUpdateColumnsWhileReduced {
		out.ColumnScoped = append(out.ColumnScoped, ColumnPrivilege{"organizations", column, "UPDATE"})
	}
	return out
}

// AcceptReducedOrgAuthGrant is base with ReducedOrgAuthPosture(base) as a second manifest readiness accepts. The River
// migration grants base only, so the grants do not move: go-api accepts the wide grant it holds today and the reduced one
// a later migration applies, and a roll in either order stays ready.
func AcceptReducedOrgAuthGrant(base RolePosture) RolePosture {
	base.AlsoAccepted = []RolePosture{ReducedOrgAuthPosture(base)}
	return base
}
