package apiservice

import (
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// apiPostureFor is the manifest go-api's readiness check holds the api role
// to: the same two switches the River migrate step reads. A malformed
// AUTH_PLATFORM_ROLES_OWNED is a configuration error, not a guess. While
// AUTH_PROXY_ORG_PROVISIONING is on it also accepts the reduced grant of the
// auth tables (CHAOS-10867), so the River migrate step that applies it and the
// go-api roll can happen in either order. Each manifest is also accepted with
// EXECUTE on the manual-trigger function (CHAOS-14827), so the migrate step
// that grants it and the go-api roll can happen in either order too.
func apiPostureFor(proxy AuthProxyConfig, lookup func(string) (string, bool)) (postgres.RolePosture, error) {
	platformRolesOwned, err := rule.OwnedFromLookup(lookup)
	if err != nil {
		return postgres.RolePosture{}, err
	}
	posture := postgres.APIPostureFor(proxy.Enabled(AuthSessions), platformRolesOwned)
	if proxy.OrgProvisioningOn() {
		posture = postgres.AcceptReducedOrgAuthGrant(posture)
	}
	return postgres.AcceptMintTriggerFunctionGrant(posture), nil
}
