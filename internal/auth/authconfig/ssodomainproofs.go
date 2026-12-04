package authconfig

import "github.com/full-chaos/dev-health-ops/internal/platform/secrets"

// EnvSSODomainProofs is the SSO domain proof switch: with it on (and AUTH_MEMBERSHIP_ROUTES, the shared limits and the
// routes' endpoint-profile rows) auth-service serves the internal SSO domain proof routes. It needs no grant of its own:
// the runtime role holds the proof table from migration 0060's posture. Default off.
const EnvSSODomainProofs = "AUTH_SSO_DOMAIN_PROOFS"

// SSODomainProofsFromLookup reads AUTH_SSO_DOMAIN_PROOFS: unset or empty is false, anything but true or false is
// refused.
func SSODomainProofsFromLookup(lookup secrets.LookupEnv) (bool, error) {
	return ownedSwitch(lookup, EnvSSODomainProofs)
}
