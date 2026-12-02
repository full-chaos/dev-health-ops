package rivermigrate

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

const (
	// envAuthProxyOrgProvisioning is go-api's AUTH_PROXY_ORG_PROVISIONING (internal/apiservice, strconv.ParseBool).
	envAuthProxyOrgProvisioning = "AUTH_PROXY_ORG_PROVISIONING"
	// envUsersOwned is AUTH_USERS_OWNED, parsed as auth-service and go-api parse it: true or false, case and space ignored.
	envUsersOwned = "AUTH_USERS_OWNED"
)

// apiPostureFromLookup is the api role manifest under go-api's switches, read as go-api reads them:
// AUTH_PROXY_SESSIONS, AUTH_PLATFORM_ROLES_OWNED and, together, AUTH_PROXY_ORG_PROVISIONING and AUTH_USERS_OWNED. Only with both of
// the last two on does auth-service own every write of memberships, org_invites and organizations that go-api made (CHAOS-10867),
// and the manifest is the reduced one go-api's readiness has accepted since the readiness change (postgres.ReducedOrgAuthPosture):
// the grant leg revokes then grants, so a rollback is a switch off plus a migrate run. It also returns the sessions switch, which
// the query-api leg reads.
func apiPostureFromLookup(lookup func(string) (string, bool)) (postgresstore.RolePosture, bool, error) {
	sessions, err := authProxySessions(lookup)
	if err != nil {
		return postgresstore.RolePosture{}, false, err
	}
	platformRolesOwned, err := rule.OwnedFromLookup(lookup)
	if err != nil {
		return postgresstore.RolePosture{}, false, err
	}
	orgProvisioning, err := orgProvisioningSwitch(lookup)
	if err != nil {
		return postgresstore.RolePosture{}, false, err
	}
	usersOwned, err := usersOwnedSwitch(lookup)
	if err != nil {
		return postgresstore.RolePosture{}, false, err
	}
	posture := postgresstore.APIPostureFor(sessions, platformRolesOwned)
	if orgProvisioning && usersOwned {
		posture = postgresstore.ReducedOrgAuthPosture(posture)
	}
	return posture, sessions, nil
}

func orgProvisioningSwitch(lookup func(string) (string, bool)) (bool, error) {
	raw, _ := lookup(envAuthProxyOrgProvisioning)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false, nil
	}
	on, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false", envAuthProxyOrgProvisioning)
	}
	return on, nil
}

func usersOwnedSwitch(lookup func(string) (string, bool)) (bool, error) {
	raw, _ := lookup(envUsersOwned)
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	}
	return false, fmt.Errorf("%s must be true or false", envUsersOwned)
}
