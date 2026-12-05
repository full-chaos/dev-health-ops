package apiservice

import "log/slog"

// SSODomainProofsEnv is AUTH_SSO_DOMAIN_PROOFS for go-api: the go-api SSO domain proof routes are registered and call
// auth-service's. The same name turns auth-service's routes on; flip auth-service first. Red commit: a stub.
const SSODomainProofsEnv = "AUTH_SSO_DOMAIN_PROOFS"

// ParseSSODomainProofs reads AUTH_SSO_DOMAIN_PROOFS for go-api. Red commit: a stub that is always off.
func ParseSSODomainProofs(lookup func(string) (string, bool), proxy AuthProxyConfig, logger *slog.Logger) bool {
	return false
}
