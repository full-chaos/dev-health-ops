package authconfig

import (
	"fmt"
	"sort"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/auth/clientaddr"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
)

// Kind is the parse type of an option value. It tells the flag layer which
// registration to make and tells --help what to print after the flag name.
type Kind uint8

const (
	// KindString is an opaque string value.
	KindString Kind = iota
	// KindDuration is a Go duration ("30s", "5m").
	KindDuration
	// KindInt is a bounded integer.
	KindInt
	// KindFloat is a bounded floating-point value.
	KindFloat
)

// Placeholder is the value name --help prints after the flag.
func (k Kind) Placeholder() string {
	switch k {
	case KindDuration:
		return "duration"
	case KindInt:
		return "n"
	case KindFloat:
		return "rate"
	default:
		return "value"
	}
}

// Option declares one operator-settable setting of auth-service.
//
// This registry is the binary's single discovery surface: --help renders from
// it, the flag layer registers from it, and Load resolves through it. A
// setting that is not declared here has no flag, so a knob cannot exist on one
// surface and be missing from another -- the four-surface wiring problem the
// worker fleet hit (CHAOS-3942) and solved the same way in
// internal/platform/config.
//
// Deliberately NOT reusing internal/platform/config's registry: that registry
// is the worker fleet's, and config.Load unconditionally resolves POSTGRES_URI,
// CLICKHOUSE_URI, WORKER_DATABASE_URI, River retention windows and PagerDuty
// OAuth secrets. Wiring auth-service through it would give the auth control
// plane the ops application schema's DSN by default, which is exactly the
// ownership boundary ACP-ADR-04 exists to draw (the auth schema and role are
// separate, and the runtime owns no DDL anywhere). The leaf packages that are
// genuinely generic -- platform/secrets, platform/health, platform/lifecycle,
// platform/logging, platform/version -- ARE reused, unchanged.
type Option struct {
	// Flag is the canonical long flag, without leading dashes. Empty for a
	// secret, which is deliberately environment-only.
	Flag string
	// Env is the 12-factor fallback consulted when the flag is absent.
	Env  string
	Kind Kind
	// Default is the documented default, printed by --help. It is
	// descriptive: the authoritative default lives at the resolution site in
	// Load.
	Default string
	Usage   string
	// Secret marks a value that must never reach a command line. Process
	// arguments are readable by anyone who can run `ps` or `docker inspect`
	// and `docker compose config` renders them verbatim, so DSNs stay in the
	// environment on purpose and --help says so.
	Secret bool
	// Group is the --help section heading.
	Group string
}

// Help section headings, in display order.
const (
	GroupRuntime  = "Process runtime"
	GroupHTTP     = "HTTP surface"
	GroupDatabase = "Database"
	GroupKeys     = "Signing keys"
	GroupSession  = "Session routes"
)

var groupOrder = []string{GroupRuntime, GroupHTTP, GroupDatabase, GroupKeys, GroupSession}

var optionRegistry = []Option{
	{
		Flag: "log-level", Env: EnvLogLevel, Kind: KindString,
		Default: "info", Group: GroupRuntime,
		Usage: "minimum log level (debug, info, warn, error)",
	},
	{
		Flag: "shutdown-timeout", Env: EnvShutdownTimeout, Kind: KindDuration,
		Default: defaultShutdownTimeout.String(), Group: GroupRuntime,
		Usage: "total budget for ordered graceful shutdown of every component",
	},
	{
		Flag: "health-check-timeout", Env: EnvHealthCheckTimeout, Kind: KindDuration,
		Default: defaultHealthCheckTimeout.String(), Group: GroupRuntime,
		Usage: "per-check bound applied to every required readiness check",
	},
	{
		Flag: "http-addr", Env: EnvAPIAddress, Kind: KindString,
		Default: defaultAPIAddress, Group: GroupHTTP,
		Usage: "host:port for the auth API surface (the session routes mount only when the session secrets are set)",
	},
	{
		Flag: "operator-http-addr", Env: EnvOperatorAddress, Kind: KindString,
		Default: defaultOperatorAddress, Group: GroupHTTP,
		Usage: "host:port for the operator surface (/healthz, /readyz, /metrics)",
	},
	{
		Flag: "internal-http-addr", Env: EnvInternalAddress, Kind: KindString, Group: GroupHTTP,
		Usage: "host:port for the internal listener: the workload-token exchange and the authorize routes alone, " +
			"with no trusted proxy; empty turns it off",
	},
	{
		Flag: "request-timeout", Env: EnvRequestTimeout, Kind: KindDuration,
		Default: defaultRequestTimeout.String(), Group: GroupHTTP,
		Usage: "per-request handler deadline applied to every API route",
	},
	{
		Flag: "max-body-bytes", Env: EnvMaxBodyBytes, Kind: KindInt,
		Default: fmt.Sprintf("%d", defaultMaxBodyBytes), Group: GroupHTTP,
		Usage: "maximum accepted request body size in bytes",
	},
	{
		Flag: "rate-limit", Env: EnvRateLimitPerSecond, Kind: KindFloat,
		Default: fmt.Sprintf("%g", defaultRateLimitPerSecond), Group: GroupHTTP,
		Usage: "sustained requests per second allowed per route bucket",
	},
	{
		Flag: "rate-limit-burst", Env: EnvRateLimitBurst, Kind: KindInt,
		Default: fmt.Sprintf("%d", defaultRateLimitBurst), Group: GroupHTTP,
		Usage: "instantaneous burst allowance per route bucket",
	},
	{
		Flag: "public-max-in-flight", Env: EnvPublicMaxInFlight, Kind: KindInt,
		Default: fmt.Sprintf("%d", defaultPublicMaxInFlight), Group: GroupHTTP,
		Usage: "in-flight cap of the key and discovery routes, separate from the shared cap",
	},
	{
		Flag: "public-rate-limit", Env: EnvPublicRateLimit, Kind: KindFloat,
		Default: fmt.Sprintf("%g", defaultPublicRateLimit), Group: GroupHTTP,
		Usage: "sustained requests per second per key and discovery route bucket",
	},
	{
		Flag: "public-rate-limit-burst", Env: EnvPublicRateLimitBurst, Kind: KindInt,
		Default: fmt.Sprintf("%d", defaultPublicRateLimitBurst), Group: GroupHTTP,
		Usage: "instantaneous burst allowance per key and discovery route bucket",
	},
	{
		Flag: "pdp-caller-rate-limit", Env: EnvPDPCallerRateLimit, Kind: KindFloat,
		Default: fmt.Sprintf("%g", defaultPDPCallerRateLimit), Group: GroupHTTP,
		Usage: "sustained requests per second one caller workload may send to one PDP route, per pod",
	},
	{
		Flag: "pdp-caller-rate-limit-burst", Env: EnvPDPCallerRateLimitBurst, Kind: KindInt,
		Default: fmt.Sprintf("%d", defaultPDPCallerRateLimitBurst), Group: GroupHTTP,
		Usage: "burst allowance of one caller workload on one PDP route, per pod; a batch costs its decision count, so it must be at least 100",
	},
	{
		Flag: "pdp-route-rate-limit", Env: EnvPDPRouteRateLimit, Kind: KindFloat,
		Default: fmt.Sprintf("%g", defaultPDPRouteRateLimit), Group: GroupHTTP,
		Usage: "sustained requests per second all callers together may send to one PDP route, per pod",
	},
	{
		Flag: "pdp-route-rate-limit-burst", Env: EnvPDPRouteRateLimitBurst, Kind: KindInt,
		Default: fmt.Sprintf("%d", defaultPDPRouteRateLimitBurst), Group: GroupHTTP,
		Usage: "burst allowance of all callers together on one PDP route, per pod",
	},
	{
		Flag: "trusted-proxies", Env: EnvTrustedProxies, Kind: KindString, Group: GroupHTTP,
		Usage: "comma-separated IP addresses and strict CIDR networks of the proxies whose single " +
			"X-Forwarded-For value names the client (the go-api proxy); \"*\" and hostnames are refused; empty trusts none",
	},
	{
		Flag: "client-addr-mode", Env: EnvClientAddrMode, Kind: KindString, Default: string(clientaddr.ModeCIDR), Group: GroupHTTP,
		Usage: "how the client address is named: cidr (the trusted-proxy list), both (a valid go-api proof, else the list) or " +
			"signed (a valid go-api proof, else the socket peer; the list is read only for GET and HEAD of the two well-known documents)",
	},
	{
		Env: EnvClientAddrVerifyKey, Kind: KindString, Secret: true, Group: GroupHTTP,
		Usage: "one or two <kid>:<key> entries (key base64url without padding, at least 32 bytes) that go-api's client-address " +
			"proofs are checked with; " + EnvClientAddrVerifyKey + "_FILE reads it from a mounted file instead. Needed by modes both and signed",
	},
	{
		Env: EnvDatabaseURI, Kind: KindString, Secret: true, Group: GroupDatabase,
		Usage: "PostgreSQL DSN for the auth-owned schema; " + EnvDatabaseURI +
			"_FILE reads it from a mounted file instead (the two are mutually exclusive)",
	},
	{
		Flag: "database-schema", Env: EnvDatabaseSchema, Kind: KindString,
		Default: defaultDatabaseSchema, Group: GroupDatabase,
		Usage: "PostgreSQL schema owned by the auth control plane (ACP-ADR-04)",
	},
	{
		Flag: "database-max-conns", Env: EnvDatabaseMaxConns, Kind: KindInt,
		Default: fmt.Sprintf("%d", defaultDatabaseMaxConns), Group: GroupDatabase,
		Usage: "maximum PostgreSQL connections held by this replica",
	},
	{
		Flag: "database-connect-timeout", Env: EnvDatabaseConnectTimeout, Kind: KindDuration,
		Default: defaultDatabaseConnectTimeout.String(), Group: GroupDatabase,
		Usage: "dial timeout for a single PostgreSQL connection attempt",
	},
	{
		Flag: "signing-key-file", Env: EnvSigningKeyFile, Kind: KindString,
		Group: GroupKeys,
		Usage: "path to the Ed25519 signing key (PKCS#8 PEM); a direct " +
			EnvSigningKeyDirect + " value is rejected (ACP-ADR-02 §4)",
	},
	{
		Flag: "signing-key-id", Env: EnvSigningKeyID, Kind: KindString,
		Group: GroupKeys,
		Usage: "JWKS `kid` for the configured signing key (ACP-ADR-02 §5)",
	},
	{
		Flag: "signing-keyset-file", Env: EnvSigningKeySetFile, Kind: KindString,
		Group: GroupKeys,
		Usage: "path to a key-set manifest (kid, rotation state and key file per key) in place of " +
			EnvSigningKeyFile + " and " + EnvSigningKeyID,
	},
	{
		Flag: "token-issuer-url", Env: EnvTokenIssuerURL, Kind: KindString,
		Group: GroupKeys,
		Usage: "https issuer of the signed access tokens (their iss) and of the discovery document; " +
			"unset, GET /.well-known/openid-configuration is not served (the JWKS still is)",
	},
	{
		Env: EnvSessionSuccessorKey, Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "32-byte session successor key, base64url without padding; " +
			EnvSessionSuccessorKey + "_FILE reads it from a mounted file instead. Set, it mounts the session routes",
	},
	{
		Flag: "jwt-audience", Env: EnvAccessTokenAudience, Kind: KindString,
		Default: defaultAccessTokenAudience, Group: GroupSession,
		Usage: "aud of the access token (go-api's JWT_AUDIENCE)",
	},
	{
		Env: EnvAuthorizeCallerSubjects, Kind: KindString, Group: GroupSession,
		Usage: "comma-separated workload principal ids (prn_ and 22 base64url characters) whose workload token (audience auth-service) POST /v1/authorize, /v1/authorize:batch and /v1/authorize:repositories accept; unset refuses every caller. Needs " +
			EnvTokenIssuerURL,
	},
	{
		Env: EnvAuthorizeWebApproverIssuer, Kind: KindString, Group: GroupSession,
		Usage: "iss of the web approver reference POST /v1/authorize accepts from " + EnvAuthorizeWebApproverCaller + " (the ACR web assertion issuer); with " +
			EnvAuthorizeWebApproverJWKSFile + " and " + EnvAuthorizeWebApproverCaller + " it turns the kind on, else it stays off with one ERROR line",
	},
	{
		Env: EnvAuthorizeWebApproverJWKSFile, Kind: KindString, Group: GroupSession,
		Usage: "path of the public JWKS (the ACR web assertion keys, Secret acr-web-assertion-jwks) the web approver reference is verified with; read on every reference",
	},
	{
		Env: EnvAuthorizeWebApproverCaller, Kind: KindString, Group: GroupSession,
		Usage: "workload principal id (prn_) of acr-api, the only caller that may present a web approver reference; it must also be in " + EnvAuthorizeCallerSubjects,
	},
	{
		Env: EnvAuthorizeNamedPrincipalCaller, Kind: KindString, Group: GroupSession,
		Usage: "workload principal id (prn_) of query-api, the only caller that may present a named principal reference (a principal's prn_ id, no session, decided without the platform role) to POST /v1/authorize; it must also be in " +
			EnvAuthorizeCallerSubjects + "; unset refuses the kind",
	},
	{
		Env: EnvSessionIssueWorkloadSubject, Kind: KindString, Group: GroupSession,
		Usage: "workload principal id (prn_ and 22 base64url characters) of go-api whose workload token POST /internal/v1/sessions accepts; unset refuses every workload token. " +
			EnvSessionIssueWorkloadSubject + "_FILE reads it from a mounted file instead (the two are mutually exclusive). Needs " +
			EnvTokenIssuerURL,
	},
	{
		Env: EnvAcrEventsWorkloadSubject, Kind: KindString, Group: GroupSession,
		Usage: "workload principal id (prn_ and 22 base64url characters) of acr-api whose workload token POST /internal/v1/acr/credential-events accepts. Unset leaves the route unmounted. Needs " +
			EnvTokenIssuerURL,
	},
	{
		Env: EnvValkeyURI, Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "Valkey URI (redis:// or rediss://, database 1) of the shared rate-limit store; " + EnvValkeyURI +
			"_FILE reads it from a mounted file instead. Required while the login, credential or social link routes mount",
	},
	{
		Env: EnvRateLimitKey, Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "key the rate-limit counters digest identifiers with, at least 32 characters; " + EnvRateLimitKey +
			"_FILE reads it from a mounted file instead. Unset, the limiter is keyed from " + EnvSessionSuccessorKey +
			" (its own HKDF subkey); needs the session secrets",
	},
	{
		Env: EnvLoginLockoutKey, Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "32-byte login lockout key, base64url without padding; " + EnvLoginLockoutKey +
			"_FILE reads it from a mounted file instead. With the session secrets it mounts POST /api/v1/auth/login",
	},
	{
		Flag: "users-owned", Env: EnvUsersOwned, Kind: KindString, Default: "false", Group: GroupSession,
		Usage: "ignored: users are always owned. true (any case) logs nothing; any other value, flag or environment (unset, empty, false or not a bool), logs one WARN at start (value class and length, never the value) and the start goes on",
	},
	{
		Flag: "sso-jit", Env: EnvSSOJIT, Kind: KindString, Default: "false", Group: GroupSession,
		Usage: "\"true\" lets a federated sign-in join a known account to the provider's organization and create a new account. A provider row must allow it too (auto_provision_users)",
	},
	{
		Flag: "sso-saml", Env: EnvSSOSAML, Kind: KindString, Default: "", Group: GroupSession,
		Usage: "\"true\" mounts the SAML sign-in routes when their settings are present, \"false\" never mounts them; unset or empty leaves the settings alone to decide",
	},
	{
		Flag: "platform-roles-owned", Env: rule.OwnedEnv, Kind: KindString, Default: "false", Group: GroupSession,
		Usage: "true when auth-service owns the platform roles: the sign-in state reads is_superuser from the auth platform role assignments. Mounts no route",
	},
	{
		Flag: "push-projection", Env: EnvPushProjection, Kind: KindString, Default: "off", Group: GroupSession,
		Usage: "on runs the External Push projection reader on this replica: it projects the external_push_credential rows of the auth outbox into external_source principals and credential_registry rows; off (default) runs none. Mounts no route",
	},
	{
		Flag: "repo-identity-projection", Env: EnvRepoIdentityProjection, Kind: KindString, Default: "off", Group: GroupSession,
		Usage: "on runs the repository identity projection reader on this replica: it upserts repository_identities from the repository_identity rows of the auth outbox (the provider sync's events); off (default) runs none. Mounts no route",
	},
	{
		Flag: "revision-feed", Env: EnvRevisionFeed, Kind: KindString, Default: "off", Group: GroupSession,
		Usage: "on gives the auth outbox publisher a Valkey sink and subscribes this replica to the revision feed channel; off (default) keeps publishing disabled. Needs " +
			EnvValkeyURI + ". Mounts no route",
	},
	{
		Flag: "social-link-routes", Env: EnvSocialLinkRoutes, Kind: KindString, Group: GroupSession, Default: "false",
		Usage: "\"true\" mounts the bearer-only social link and unlink routes (POST /v1/identities/social, DELETE /v1/identities/social/{id}); needs the session secrets",
	},
	{
		Flag: "membership-routes", Env: EnvMembershipRoutes, Kind: KindString, Group: GroupSession, Default: "false",
		Usage: "\"true\" mounts the internal membership, invite and organization deprovision routes go-api calls with its service credential; needs " +
			EnvInviteTokenSecret + " (" + EnvInviteTokenSecretPrevious + " is optional)",
	},
	{
		Env: EnvInviteTokenSecret, Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "signing key of new invite tokens (go-api's LINK_TOKEN_SECRET); " +
			EnvInviteTokenSecret + "_FILE reads it from a mounted file instead. Required while " + EnvMembershipRoutes + " is true",
	},
	{
		Env: EnvInviteTokenSecretPrevious, Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "retired invite token key, accepted and never used to sign (go-api's LINK_TOKEN_SECRET_PREVIOUS); " +
			EnvInviteTokenSecretPrevious + "_FILE reads it from a mounted file instead. Optional: unset or empty, no previous key is accepted",
	},
	{
		Flag: "social-github-client-id", Env: "SOCIAL_GITHUB_CLIENT_ID", Kind: KindString, Group: GroupSession,
		Usage: "GitHub OAuth client id for POST /api/v1/auth/social-login (go-api's setting)",
	},
	{
		Env: "SOCIAL_GITHUB_CLIENT_SECRET", Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "GitHub OAuth client secret; SOCIAL_GITHUB_CLIENT_SECRET_FILE reads it from a mounted file instead",
	},
	{
		Flag: "social-gitlab-client-id", Env: "SOCIAL_GITLAB_CLIENT_ID", Kind: KindString, Group: GroupSession,
		Usage: "GitLab OAuth client id for POST /api/v1/auth/social-login (go-api's setting)",
	},
	{
		Env: "SOCIAL_GITLAB_CLIENT_SECRET", Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "GitLab OAuth client secret; SOCIAL_GITLAB_CLIENT_SECRET_FILE reads it from a mounted file instead",
	},
	{
		Flag: "social-google-client-id", Env: "SOCIAL_GOOGLE_CLIENT_ID", Kind: KindString, Group: GroupSession,
		Usage: "Google OAuth client id for POST /api/v1/auth/social-login (go-api's setting)",
	},
	{
		Env: "SOCIAL_GOOGLE_CLIENT_SECRET", Kind: KindString, Secret: true, Group: GroupSession,
		Usage: "Google OAuth client secret; SOCIAL_GOOGLE_CLIENT_SECRET_FILE reads it from a mounted file instead",
	},
}

// Options returns the declared option set in registry order.
func Options() []Option {
	return append([]Option(nil), optionRegistry...)
}

// HelpText renders the option registry as the binary's --help output.
func HelpText() string {
	var out strings.Builder
	fmt.Fprintf(&out, "%s -- Auth Control Plane service (dormant unless the session secrets are set)\n\n", Service)
	fmt.Fprintf(&out, "Usage:\n  %s [options]\n\n", Service)
	fmt.Fprint(&out, "Options:\n  --version\n        print build metadata as JSON and exit\n  --healthcheck\n        probe this deployment's own operator /readyz over loopback; exit 0 only on 200\n  --help\n        print this message and exit\n")

	byGroup := make(map[string][]Option, len(groupOrder))
	for _, option := range optionRegistry {
		byGroup[option.Group] = append(byGroup[option.Group], option)
	}
	for _, group := range groupOrder {
		options := byGroup[group]
		if len(options) == 0 {
			continue
		}
		sort.SliceStable(options, func(i, j int) bool { return options[i].Env < options[j].Env })
		fmt.Fprintf(&out, "\n%s:\n", group)
		for _, option := range options {
			if option.Secret {
				fmt.Fprintf(&out, "  %s (environment only -- never a flag)\n", option.Env)
			} else {
				fmt.Fprintf(&out, "  --%s %s (env %s)\n", option.Flag, option.Kind.Placeholder(), option.Env)
			}
			fmt.Fprintf(&out, "        %s\n", option.Usage)
			if option.Default != "" {
				fmt.Fprintf(&out, "        default: %s\n", option.Default)
			}
		}
	}
	return out.String()
}
