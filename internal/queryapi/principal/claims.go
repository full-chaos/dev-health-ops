// Package principal holds query-api's edge verifier for user access tokens
// and the v1 claim schema of the retired effective-principal envelope
// (CHAOS-4366 Wave 0). query-api has no envelope verifier (CHAOS-6759): it
// refuses the envelope like any unaccepted bearer, and tests use Claims to
// present one.
//
// The Python edge (src/dev_health_ops/api/graphql/principal_envelope.py)
// minted a short-lived, audience-bound, EdDSA-signed JWT carrying user
// identity, org, permissions, superuser state, active impersonation,
// licensed features/tier, and token_version.
//
// Claims mirrors that envelope's v1 claim schema field-for-field. See
// SupportedSchemaVersion's doc comment for the versioning contract.
package principal

import "github.com/golang-jwt/jwt/v5"

// SupportedSchemaVersion is the only envelope claim-schema version (`v`)
// the issuer minted. The issuer bumped `v` whenever a claim was added,
// removed, or its meaning changed (principal_envelope.py's module
// docstring); a verifier that did not check `v` would silently accept a
// schema it was not written against.
const SupportedSchemaVersion = 1

// Claims is the effective-principal envelope's v1 claim schema. Field
// names and JSON tags match principal_envelope.py's
// EffectivePrincipalEnvelopeClaims exactly; iss/sub/aud/exp/iat/jti come
// from the embedded jwt.RegisteredClaims (sub = user id, matching the
// Python side's `sub` claim).
type Claims struct {
	SchemaVersion       int      `json:"v"`
	OrgID               string   `json:"org_id"`
	Role                string   `json:"role"`
	IsSuperuser         bool     `json:"is_superuser"`
	IsSuperuserVerified bool     `json:"is_superuser_verified"`
	Permissions         []string `json:"permissions"`
	TokenVersion        int      `json:"token_version"`
	Tier                string   `json:"tier"`
	LicensedFeatures    []string `json:"licensed_features"`
	ImpersonatedBy      *string  `json:"impersonated_by,omitempty"`
	ImpersonationActive bool     `json:"impersonation_active"`
	jwt.RegisteredClaims
}

// G-14 position (CHAOS-4738): Permissions, Tier and LicensedFeatures stay on
// the wire. The envelope lives 60 seconds and is minted per request, so stale
// entitlement rides along for at most that long; it is an authorization input
// the issuer computed, not a session credential. No consumer reads them: query-api
// has no envelope verifier.

// UserID returns the envelope subject -- the authenticated user's id.
// Exists so callers read "user id" as a named concept rather than
// reaching into the embedded RegisteredClaims.Subject directly.
func (c *Claims) UserID() string {
	return c.Subject
}
