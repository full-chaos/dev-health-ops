package authconfig

import "github.com/full-chaos/dev-health-ops/internal/platform/secrets"

// EnvOrgWritesOwned is the organization writes switch: auth-service serves the organization profile and onboarding
// writes to go-api's public.organizations (the internal organization write routes) and its runtime role holds the grants
// for them (authschema.OrganizationWriteGrants). The same key turns go-api's caller on.
const EnvOrgWritesOwned = "AUTH_ORG_WRITES_OWNED"

// OrgWritesOwnedFromLookup reads AUTH_ORG_WRITES_OWNED: true is on; unset, empty, false and any value that is not a bool
// are off (WarnInvalidOwnedSwitches reports the last). The grants pass and auth-service use it so every process agrees on
// the switch.
func OrgWritesOwnedFromLookup(lookup secrets.LookupEnv) bool {
	on, _ := ownedSwitchValue(lookup, EnvOrgWritesOwned)
	return on
}
