package apiservice

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/textproto"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/clientip"
	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/auth/clientaddr"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/workloadinput"
)

// AuthAggregate is one routing unit of the /api/v1/auth/* proxy to
// auth-service (CHAOS-10231). Each has one flag; off, go-api serves it. The
// oauth aggregate (CHAOS-12255) is auth-service's OAuth authorize pair, which
// go-api does not serve with its flag off.
type AuthAggregate string

const (
	AuthSessions    AuthAggregate = "sessions"
	AuthLocalLogin  AuthAggregate = "local_login"
	AuthCredentials AuthAggregate = "credentials"
	AuthSocial      AuthAggregate = "social"
	AuthOIDC        AuthAggregate = "oidc"
	AuthSAML        AuthAggregate = "saml"
	AuthOAuth       AuthAggregate = "oauth"
)

// AuthAggregates is every aggregate, in flag order.
var AuthAggregates = []AuthAggregate{AuthSessions, AuthLocalLogin, AuthCredentials, AuthSocial, AuthOIDC, AuthSAML, AuthOAuth}

// EnvAuthProxyURL is auth-service's base URL (scheme and host only).
const EnvAuthProxyURL = "AUTH_PROXY_URL"

// EnvAuthProxyOrgProvisioning is the switch that sends an organization
// reactivation (PATCH is_active=true) to auth-service first (CHAOS-11858). It
// is no aggregate: it moves no /api/v1/auth route, needs no sessions flag, and
// is off by default.
const EnvAuthProxyOrgProvisioning = "AUTH_PROXY_ORG_PROVISIONING"

// EnvOrgWritesOwned is the organization writes switch (the same key auth-service and auth-migrate read): on, go-api's
// organization profile PATCH, onboarding skip and admin PATCH (name, description, settings) are written by
// auth-service's organization write routes, and the delete and the is_active reconcile only read is_active back. It
// needs AUTH_PROXY_ORG_PROVISIONING (the workload client); without it every such write answers 503.
const EnvOrgWritesOwned = "AUTH_ORG_WRITES_OWNED"

// EnvAuthProxyImpersonation is the switch that sends the admin impersonation start and stop to auth-service's
// delegated session routes (CHAOS-12908). It is no aggregate: it moves no /api/v1/auth route, and it is off by
// default. It needs AUTH_PROXY_SESSIONS: the base session of a delegated session is an auth-service session.
const EnvAuthProxyImpersonation = "AUTH_PROXY_IMPERSONATION"

// EnvAuthProxyServiceAccountKeys is the switch of the admin service account key routes (CHAOS-9262) and lifecycle
// routes (CHAOS-13320): on, go-api sends issue, rotate, revoke and list, and create, disable, enable and owner, to
// auth-service with its workload token; off, the key routes answer 503 config_missing and the lifecycle routes are not
// mounted (their paths answer 404 as before). It is no aggregate and is off by default.
const EnvAuthProxyServiceAccountKeys = admin.EnvServiceAccountKeys

// AuthProxyFlagEnv is the routing flag of an aggregate, AUTH_PROXY_<NAME>.
func AuthProxyFlagEnv(a AuthAggregate) string { return "AUTH_PROXY_" + strings.ToUpper(string(a)) }

// maxAuthProxyResponseBytes bounds one auth-service answer.
const maxAuthProxyResponseBytes = 1 << 20

// defaultAuthProxyTimeout bounds one upstream exchange when the route's own
// deadline is later.
const defaultAuthProxyTimeout = 10 * time.Second

// AuthProxyConfig is the proxy's routing state. The zero value serves every
// route in go-api.
type AuthProxyConfig struct {
	Upstream *url.URL
	On       map[AuthAggregate]bool
	// Timeout bounds one upstream exchange; zero means defaultAuthProxyTimeout.
	Timeout time.Duration
	// OrgProvisioning is AUTH_PROXY_ORG_PROVISIONING.
	OrgProvisioning bool
	// Impersonation is AUTH_PROXY_IMPERSONATION.
	Impersonation bool
	// invalid lists the switches whose value is not a bool, for WarnInvalidSwitches.
	invalid []invalidSwitch
	// ServiceAccountKeys is AUTH_PROXY_SERVICE_ACCOUNT_KEYS.
	ServiceAccountKeys bool
	// OrgWritesOwned is AUTH_ORG_WRITES_OWNED.
	OrgWritesOwned bool
	// ClientAddrKey is AUTH_CLIENT_ADDR_SIGNING_KEY: with it every forward and every session issue carries a proof of
	// the X-Forwarded-For value (internal/auth/clientaddr, CHAOS-11645). nil sends no proof.
	ClientAddrKey *clientaddr.ProofKey
}

// Enabled reports whether a's routes go to auth-service.
func (c AuthProxyConfig) Enabled(a AuthAggregate) bool { return c.Upstream != nil && c.On[a] }

// OrgProvisioningOn reports whether go-api reactivates organizations through
// auth-service.
func (c AuthProxyConfig) OrgProvisioningOn() bool { return c.Upstream != nil && c.OrgProvisioning }

// ImpersonationOn reports whether go-api starts and ends the admin impersonation session through auth-service.
func (c AuthProxyConfig) ImpersonationOn() bool { return c.Upstream != nil && c.Impersonation }

// invalidSwitch is a switch whose value is not a bool: its name, the value's length (never the value) and the side it
// reads as.
type invalidSwitch struct {
	name   string
	length int
	on     bool
}

// AuthProxySwitchIgnoredMetric counts the go-api starts that read an auth switch whose value is not a bool, by switch name.
const AuthProxySwitchIgnoredMetric = "devhealth_api_auth_proxy_switch_ignored_total"

var authProxySwitchIgnored = func() metric.Int64Counter {
	counter, err := authProxyMeter.Int64Counter(AuthProxySwitchIgnoredMetric,
		metric.WithDescription("Starts that read an auth switch of go-api whose value is not a bool, by switch name: an AUTH_PROXY_* flag reads as on where go-api can run with it on, else off; AUTH_ORG_WRITES_OWNED reads as off."))
	if err != nil {
		counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter(AuthProxySwitchIgnoredMetric)
	}
	return counter
}()

// WarnInvalidSwitches writes one WARN and ticks devhealth_api_auth_proxy_switch_ignored_total{name} once for each switch
// whose value ParseAuthProxyConfig could not read, also when the parse returned an error: the line has the name,
// value_class invalid, the value length (never the value) and the side the switch reads as (product rule 3).
func (c AuthProxyConfig) WarnInvalidSwitches(ctx context.Context, logger *slog.Logger) {
	for _, s := range c.invalid {
		side := "off"
		if s.on {
			side = "on"
		}
		logger.WarnContext(ctx, s.name+" ignored: not a valid bool, read as "+side, slog.String("name", s.name),
			slog.String("value_class", "invalid"), slog.Int("value_len", s.length))
		authProxySwitchIgnored.Add(ctx, 1, metric.WithAttributes(attribute.String("name", s.name)))
	}
}

// readInvalidAsOff turns the named invalid AUTH_PROXY_* flags (every one when names is empty) off: go-api cannot run
// with them on (no usable AUTH_PROXY_URL, or an aggregate that issues refresh credentials without AUTH_PROXY_SESSIONS).
func (c *AuthProxyConfig) readInvalidAsOff(names ...string) {
	for index, s := range c.invalid {
		if !s.on || (len(names) > 0 && !slices.Contains(names, s.name)) {
			continue
		}
		c.invalid[index].on = false
		switch s.name {
		case EnvAuthProxyOrgProvisioning:
			c.OrgProvisioning = false
		case EnvAuthProxyImpersonation:
			c.Impersonation = false
		case EnvAuthProxyServiceAccountKeys:
			c.ServiceAccountKeys = false
		}
		for _, aggregate := range AuthAggregates {
			if AuthProxyFlagEnv(aggregate) == s.name {
				c.On[aggregate] = false
			}
		}
	}
}

// anyProxyOn reports whether any AUTH_PROXY_* flag reads as on.
func (c AuthProxyConfig) anyProxyOn() bool {
	if c.OrgProvisioning || c.Impersonation || c.ServiceAccountKeys {
		return true
	}
	for _, on := range c.On {
		if on {
			return true
		}
	}
	return false
}

// proxySwitch reads one AUTH_PROXY_* flag. Unset or blank is off and not set; a value strconv.ParseBool reads is that
// value; any other value reads as on, the side that owns the data in prod (the routes stay with auth-service), and is
// listed for WarnInvalidSwitches. ParseAuthProxyConfig turns it off where go-api cannot run with it on.
func (c *AuthProxyConfig) proxySwitch(lookup func(string) (string, bool), name string) (on, set bool) {
	raw, ok := lookup(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return false, false
	}
	on, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		c.invalid = append(c.invalid, invalidSwitch{name: name, length: len(raw), on: true})
		return true, true
	}
	return on, true
}

// ServiceAccountKeysOn reports whether the admin service account key routes call auth-service.
func (c AuthProxyConfig) ServiceAccountKeysOn() bool {
	return c.Upstream != nil && c.ServiceAccountKeys
}

// ParseAuthProxyConfig reads AUTH_PROXY_URL and the AUTH_PROXY_<aggregate>
// flags. Every flag defaults off. It refuses a flag without a URL, a URL
// that is not a bare http(s) origin, and any aggregate that mints refresh
// credentials while sessions stay in go-api: the credential would have no
// owner able to rotate it. A switch value that is not a bool refuses nothing
// (product rule 3): an AUTH_PROXY_* flag reads as on where go-api can run with
// it on (a usable AUTH_PROXY_URL; for an aggregate that issues refresh
// credentials, AUTH_PROXY_SESSIONS on), else off; AUTH_ORG_WRITES_OWNED (read as
// auth-service reads it) reads as off. The returned config carries those
// switches for WarnInvalidSwitches also with an error.
func ParseAuthProxyConfig(lookup func(string) (string, bool)) (AuthProxyConfig, error) {
	cfg := AuthProxyConfig{On: map[AuthAggregate]bool{}}
	for _, aggregate := range AuthAggregates {
		if on, set := cfg.proxySwitch(lookup, AuthProxyFlagEnv(aggregate)); set {
			cfg.On[aggregate] = on
		}
	}
	cfg.OrgProvisioning, _ = cfg.proxySwitch(lookup, EnvAuthProxyOrgProvisioning)
	if raw, ok := lookup(EnvOrgWritesOwned); ok {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "", "false":
		case "true":
			cfg.OrgWritesOwned = true
		default:
			cfg.invalid = append(cfg.invalid, invalidSwitch{name: EnvOrgWritesOwned, length: len(raw)})
		}
	}
	cfg.Impersonation, _ = cfg.proxySwitch(lookup, EnvAuthProxyImpersonation)
	cfg.ServiceAccountKeys, _ = cfg.proxySwitch(lookup, EnvAuthProxyServiceAccountKeys)
	reported := AuthProxyConfig{invalid: cfg.invalid}
	rawKey, _ := lookup(clientaddr.EnvSigningKey)
	key, err := clientaddr.ParseSigningKey(rawKey)
	if err != nil {
		return reported, err
	}
	cfg.ClientAddrKey = key
	raw, _ := lookup(EnvAuthProxyURL)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		cfg.readInvalidAsOff()
		if cfg.anyProxyOn() {
			return AuthProxyConfig{invalid: cfg.invalid}, fmt.Errorf("an AUTH_PROXY_* flag is on but %s is not set", EnvAuthProxyURL)
		}
		return cfg, nil
	}
	upstream, ok := workloadinput.ParseOrigin(raw)
	if !ok {
		cfg.readInvalidAsOff()
		return AuthProxyConfig{invalid: cfg.invalid}, fmt.Errorf("%s must be an http(s) origin such as http://auth-service:8095, with no path, query or credentials", EnvAuthProxyURL)
	}
	cfg.Upstream = upstream
	if !cfg.On[AuthSessions] {
		var minting []string
		for _, aggregate := range AuthAggregates[1:] {
			minting = append(minting, AuthProxyFlagEnv(aggregate))
		}
		cfg.readInvalidAsOff(minting...)
		for _, aggregate := range AuthAggregates[1:] {
			if cfg.On[aggregate] {
				return AuthProxyConfig{invalid: cfg.invalid}, fmt.Errorf("%s needs %s: the refresh credentials it issues are rotated only by the sessions owner",
					AuthProxyFlagEnv(aggregate), AuthProxyFlagEnv(AuthSessions))
			}
		}
	}
	return cfg, nil
}

// sessionIssuer is the client of auth-service's session issue route when
// auth-service owns sessions, built from the workload token of cred; nil when
// go-api owns them. Sessions on without a usable credential is a start-up
// error: every sign-in would answer 503.
func sessionIssuer(cfg AuthProxyConfig, cred sessionCredential) (sessionissue.Issuer, error) {
	if !cfg.Enabled(AuthSessions) {
		return nil, nil
	}
	client, err := sessionissue.NewWorkload(cfg.Upstream, cred.workload, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("%s is on: %w", AuthProxyFlagEnv(AuthSessions), err)
	}
	client.SetClientAddrProof(cfg.ClientAddrKey)
	return client, nil
}

var (
	impersonationConfigInvalid = func() metric.Int64Gauge {
		gauge, err := authProxyMeter.Int64Gauge("devhealth_api_auth_proxy_impersonation_config_invalid",
			metric.WithDescription("1 when AUTH_PROXY_IMPERSONATION is on without AUTH_PROXY_SESSIONS, so every impersonation start answers 503; else 0."))
		if err != nil {
			gauge, _ = otel.GetMeterProvider().Meter("noop").Int64Gauge("devhealth_api_auth_proxy_impersonation_config_invalid")
		}
		return gauge
	}()
)

// unavailableDelegator is the Delegator of AUTH_PROXY_IMPERSONATION on without AUTH_PROXY_SESSIONS: it starts and ends
// nothing, so the impersonation routes answer 503 and never fall back to a go-api session.
type unavailableDelegator struct{}

func (unavailableDelegator) StartDelegated(context.Context, *http.Request, sessionissue.DelegatedRequest) (sessionissue.DelegatedSession, error) {
	return sessionissue.DelegatedSession{}, fmt.Errorf("%w: %s needs %s", sessionissue.ErrUnavailable, EnvAuthProxyImpersonation, AuthProxyFlagEnv(AuthSessions))
}

func (unavailableDelegator) EndDelegated(context.Context, *http.Request, uuid.UUID) error {
	return fmt.Errorf("%w: %s needs %s", sessionissue.ErrUnavailable, EnvAuthProxyImpersonation, AuthProxyFlagEnv(AuthSessions))
}

// impersonationDelegator is the Delegator of the admin impersonation routes when AUTH_PROXY_IMPERSONATION is on: the
// session issue client (the same credential), or, without AUTH_PROXY_SESSIONS, one that refuses every call. That
// combination logs one ERROR line and sets the config gauge; it does not stop the start-up (D6465). Nil when off.
func impersonationDelegator(ctx context.Context, cfg AuthProxyConfig, issuer sessionissue.Issuer, logger *slog.Logger) sessionissue.Delegator {
	if !cfg.ImpersonationOn() {
		impersonationConfigInvalid.Record(ctx, 0)
		return nil
	}
	if client, ok := issuer.(*sessionissue.Client); ok && cfg.Enabled(AuthSessions) {
		impersonationConfigInvalid.Record(ctx, 0)
		return client
	}
	impersonationConfigInvalid.Record(ctx, 1)
	logger.ErrorContext(ctx, "AUTH_PROXY_IMPERSONATION is on without AUTH_PROXY_SESSIONS: every impersonation start and stop answers 503",
		slog.String("flag", EnvAuthProxyImpersonation), slog.String("needs", AuthProxyFlagEnv(AuthSessions)))
	return unavailableDelegator{}
}

// orgLifecycleClient is the client of auth-service's organization reactivate and
// suspend routes when AUTH_PROXY_ORG_PROVISIONING is on, built from the
// workload token of cred; nil when off, so go-api's PATCH never calls
// auth-service. On without a usable credential is a start-up error: every
// change would answer 503.
func orgLifecycleClient(cfg AuthProxyConfig, cred provisioningCredential) (*orgreactivate.Client, error) {
	if !cfg.OrgProvisioningOn() {
		return nil, nil
	}
	client, err := orgreactivate.NewWorkload(cfg.Upstream, cred.workload, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("%s is on: %w", EnvAuthProxyOrgProvisioning, err)
	}
	return client, nil
}

var orgWritesConfigInvalid = func() metric.Int64Gauge {
	gauge, err := authProxyMeter.Int64Gauge("devhealth_api_auth_proxy_org_writes_config_invalid",
		metric.WithDescription("1 when AUTH_ORG_WRITES_OWNED is on without AUTH_PROXY_ORG_PROVISIONING, so every organization write it moves answers 503; else 0."))
	if err != nil {
		gauge, _ = otel.GetMeterProvider().Meter("noop").Int64Gauge("devhealth_api_auth_proxy_org_writes_config_invalid")
	}
	return gauge
}()

// unavailableOrgWriter is the organization writer of AUTH_ORG_WRITES_OWNED on without AUTH_PROXY_ORG_PROVISIONING: it
// writes nothing, so the moved writes answer 503 and never fall back to go-api's own write.
type unavailableOrgWriter struct{}

func (unavailableOrgWriter) Profile(context.Context, uuid.UUID, uuid.UUID, *string, *string) error {
	return fmt.Errorf("%w: %s needs %s", orgreactivate.ErrUnavailable, EnvOrgWritesOwned, EnvAuthProxyOrgProvisioning)
}

func (unavailableOrgWriter) OnboardingSkip(context.Context, uuid.UUID, uuid.UUID) error {
	return fmt.Errorf("%w: %s needs %s", orgreactivate.ErrUnavailable, EnvOrgWritesOwned, EnvAuthProxyOrgProvisioning)
}

func (unavailableOrgWriter) AdminUpdate(context.Context, uuid.UUID, uuid.UUID, *string, *string, json.RawMessage) error {
	return fmt.Errorf("%w: %s needs %s", orgreactivate.ErrUnavailable, EnvOrgWritesOwned, EnvAuthProxyOrgProvisioning)
}

func (unavailableOrgWriter) TierApply(context.Context, uuid.UUID, orgreactivate.TierIntent) (orgreactivate.TierApplied, error) {
	return orgreactivate.TierApplied{}, fmt.Errorf("%w: %s needs %s", orgreactivate.ErrUnavailable, EnvOrgWritesOwned, EnvAuthProxyOrgProvisioning)
}

// orgWriter is the organization writer when AUTH_ORG_WRITES_OWNED is on: the organization client (the same workload
// credential), or, without AUTH_PROXY_ORG_PROVISIONING, one that refuses every write. That combination logs one ERROR
// line and sets the config gauge; it does not stop the start-up (D6465). Nil when off.
func orgWriter(ctx context.Context, cfg AuthProxyConfig, client *orgreactivate.Client, logger *slog.Logger) orgreactivate.OrgWriter {
	if !cfg.OrgWritesOwned {
		orgWritesConfigInvalid.Record(ctx, 0)
		return nil
	}
	if client != nil {
		orgWritesConfigInvalid.Record(ctx, 0)
		return client
	}
	orgWritesConfigInvalid.Record(ctx, 1)
	logger.ErrorContext(ctx, "AUTH_ORG_WRITES_OWNED is on without AUTH_PROXY_ORG_PROVISIONING: every organization write it moves answers 503",
		slog.String("flag", EnvOrgWritesOwned), slog.String("needs", EnvAuthProxyOrgProvisioning))
	return unavailableOrgWriter{}
}

// orgReactivator is the reactivate side of orgLifecycleClient (nil when off).
func orgReactivator(cfg AuthProxyConfig, cred provisioningCredential) (orgreactivate.Reactivator, error) {
	client, err := orgLifecycleClient(cfg, cred)
	if client == nil {
		return nil, err
	}
	return client, nil
}

// orgSuspender is the suspend side of orgLifecycleClient (nil when off).
func orgSuspender(cfg AuthProxyConfig, cred provisioningCredential) (orgreactivate.Suspender, error) {
	client, err := orgLifecycleClient(cfg, cred)
	if client == nil {
		return nil, err
	}
	return client, nil
}

// logAuthProxyRouting states, at Info, the routing go-api starts with: each
// aggregate on or off and the upstream host (never a credential, path or
// query), whatever set the flags.
func logAuthProxyRouting(ctx context.Context, logger *slog.Logger, cfg AuthProxyConfig) {
	host := ""
	if cfg.Upstream != nil {
		host = cfg.Upstream.Host
	}
	attrs := []slog.Attr{slog.String("upstream_host", host)}
	for _, aggregate := range AuthAggregates {
		attrs = append(attrs, slog.Bool(string(aggregate), cfg.Enabled(aggregate)))
	}
	attrs = append(attrs, slog.Bool("org_provisioning", cfg.OrgProvisioningOn()), slog.Bool("org_writes_owned", cfg.OrgWritesOwned),
		slog.Bool("service_account_keys", cfg.ServiceAccountKeysOn()),
		slog.Bool("client_addr_proof", cfg.ClientAddrKey != nil))
	logger.LogAttrs(ctx, slog.LevelInfo, "auth proxy routing", attrs...)
}

// sessionProxyRoutes are the internal/api/session routes the proxy takes over
// through session.Deps.Inner, so go-api's guard, body checks, validator and
// rate limiter still run before a forward. Keyed "METHOD pattern".
var sessionProxyRoutes = map[string]AuthAggregate{
	"POST /api/v1/auth/refresh":             AuthSessions,
	"POST /api/v1/auth/logout":              AuthSessions,
	"POST /api/v1/auth/validate":            AuthSessions,
	"POST /api/v1/auth/switch-org":          AuthSessions,
	"POST /api/v1/auth/login":               AuthLocalLogin,
	"POST /api/v1/auth/register":            AuthCredentials,
	"GET /api/v1/auth/verify":               AuthCredentials,
	"POST /api/v1/auth/resend-verification": AuthCredentials,
	"POST /api/v1/auth/forgot-password":     AuthCredentials,
	"POST /api/v1/auth/reset-password":      AuthCredentials,
	"POST /api/v1/auth/change-password":     AuthCredentials,
	"POST /api/v1/auth/social-login":        AuthSocial,
}

// routeProxyRoutes are the internal/api/sso sign-in routes, forwarded through
// sso.Deps.Inner behind go-api's guard and its body checks.
var routeProxyRoutes = map[string]AuthAggregate{
	"POST /api/v1/auth/oidc/{provider_id}/authorize": AuthOIDC,
	"POST /api/v1/auth/oidc/{provider_id}/callback":  AuthOIDC,
	"GET /api/v1/auth/saml/{provider_id}/metadata":   AuthSAML,
	"POST /api/v1/auth/saml/{provider_id}/initiate":  AuthSAML,
	"POST /api/v1/auth/saml/{provider_id}/acs":       AuthSAML,
}

// oauthPairProxyRoutes are the internal/api/sso OAuth sign-in routes, forwarded through sso.Deps.Inner like routeProxyRoutes.
// Keyed by auth-service's own patterns: go-api mounts no route with these keys (oauthPairPattern), so no per-route series is
// seeded for them.
var oauthPairProxyRoutes = map[string]AuthAggregate{
	"POST /api/v1/auth/oauth/{provider_id}/authorize": AuthOIDC,
	"GET /api/v1/auth/oauth/{provider_id}/authorize":  AuthOIDC,
	"POST /api/v1/auth/oauth/{provider_id}/callback":  AuthOIDC,
}

// oauthPairPattern is the one pattern internal/api/sso mounts for its three OAuth sign-in routes (net/http refuses the
// overlapping patterns); the pair names each dispatched route to Inner with auth-service's own pattern above. Its POST and GET
// carry the body-keeping wrapper under AuthOIDC; the other methods answer go-api's own 405 or 404.
const oauthPairPattern = "/api/v1/auth/oauth/{first}/{second}"

// oauthPairAggregate is the aggregate the wrapper of a mounted OAuth pair route counts under, if any.
func oauthPairAggregate(method, pattern string) (AuthAggregate, bool) {
	if pattern == oauthPairPattern && (method == http.MethodPost || method == http.MethodGet) {
		return AuthOIDC, true
	}
	return "", false
}

// ownerAuthenticatedRoutes are the proxied routes that auth-service alone authenticates, validates and limits once
// their aggregate is on: go-api forwards them unread, with no body validator or rate limiter of its own, and its scope
// layers skip them (ScopeExemptRoutes), so go-api reads no store for a token addressed to auth-service (D6440). The one
// front check left, on switch-org and POST /oauth/authorize, is the guard's impersonating-caller refusal, which passes
// that token on. Off, a route keeps go-api's local chain; POST /oauth/authorize has none and is mounted only on.
var ownerAuthenticatedRoutes = map[string]AuthAggregate{
	"POST /api/v1/auth/change-password": AuthCredentials,
	"POST /api/v1/auth/switch-org":      AuthSessions,
	"POST /oauth/authorize":             AuthOAuth,
}

// ScopeExemptRoutes is the set of "METHOD path" routes the scope layers skip because auth-service authenticates
// them: the owner-authenticated routes whose aggregate is on. Empty when every such aggregate is off.
func (c AuthProxyConfig) ScopeExemptRoutes() map[string]bool {
	out := map[string]bool{}
	for route, aggregate := range ownerAuthenticatedRoutes {
		if c.Enabled(aggregate) {
			out[route] = true
		}
	}
	return out
}

// oauthProxyRoutes are the routes of auth-service's OAuth authorization server go-api forwards under AUTH_PROXY_OAUTH
// (oauthRoutes), at the same path: the authorize pair alone. go-api has no route of its own there.
var oauthProxyRoutes = map[string]AuthAggregate{
	"GET /oauth/authorize":  AuthOAuth,
	"POST /oauth/authorize": AuthOAuth,
}

// patternAggregate is both maps by pattern alone: every mapped pattern has
// one method.
var patternAggregate = func() map[string]AuthAggregate {
	out := map[string]AuthAggregate{}
	for _, routes := range []map[string]AuthAggregate{sessionProxyRoutes, routeProxyRoutes, oauthPairProxyRoutes} {
		for key, aggregate := range routes {
			_, pattern, _ := strings.Cut(key, " ")
			out[pattern] = aggregate
		}
	}
	return out
}()

const (
	outcomeForwarded     = "forwarded"
	outcomeLocal         = "local"
	outcomeUpstreamError = "upstream_error"
)

var (
	authProxyMeter    = otel.Meter("github.com/full-chaos/dev-health-ops/internal/apiservice/authproxy")
	authProxyRequests = func() metric.Int64Counter {
		counter, err := authProxyMeter.Int64Counter("devhealth_api_auth_proxy_requests_total",
			metric.WithDescription("Requests to the proxied /api/v1/auth/* routes, by aggregate and outcome (forwarded, local, upstream_error)."))
		if err != nil {
			counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter("devhealth_api_auth_proxy_requests_total")
		}
		return counter
	}()
	authProxyDuration = func() metric.Float64Histogram {
		histogram, err := authProxyMeter.Float64Histogram("devhealth_api_auth_proxy_upstream_duration_seconds",
			metric.WithDescription("Time to the end of one auth-service exchange, by aggregate."))
		if err != nil {
			histogram, _ = otel.GetMeterProvider().Meter("noop").Float64Histogram("devhealth_api_auth_proxy_upstream_duration_seconds")
		}
		return histogram
	}()
)

// hopHeaders are never forwarded in either direction (RFC 9110 §7.6.1).
var hopHeaders = []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer",
	"Transfer-Encoding", "Upgrade"}

// clientAddressHeaders are dropped from the inbound request, with every
// X-Forwarded-* and X-Original-* field: auth-service learns the client only
// from the X-Forwarded-For go-api writes.
var clientAddressHeaders = []string{"Forwarded", "X-Real-Ip", "X-Client-Ip", "True-Client-Ip", "Cf-Connecting-Ip", "X-Cluster-Client-Ip",
	"Fastly-Client-Ip"}

var clientAddressPrefixes = []string{"X-Forwarded-", "X-Original-"}

// upstreamRequestIDHeader carries auth-service's own server-minted request id.
const upstreamRequestIDHeader = "X-Auth-Request-ID"

type authProxy struct {
	cfg       AuthProxyConfig
	logger    *slog.Logger
	transport http.RoundTripper
	// now and fallbackLogged rate-limit the flag-on local-answer line (logLocalAnswer), per route.
	now            func() time.Time
	fallbackMu     sync.Mutex
	fallbackLogged map[string]time.Time
	// refuseImpersonating, when set, fronts the owner-authenticated routes, which skip the scope layers.
	refuseImpersonating func(http.Handler) http.Handler
}

// withImpersonatingCallerRefusal makes the owner-authenticated routes refuse an admin bearer with a live go-api impersonation row.
func (p *authProxy) withImpersonatingCallerRefusal(guard *policy.Guard) *authProxy {
	if guard != nil {
		p.refuseImpersonating = guard.RefuseImpersonatingCaller
	}
	return p
}

func newAuthProxy(cfg AuthProxyConfig, logger *slog.Logger) *authProxy {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultAuthProxyTimeout
	}
	// No proxy from the environment, no redirect following (a RoundTripper
	// follows none), and no shared connection pool with other clients.
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
		ForceAttemptHTTP2:     true,
	}
	return &authProxy{cfg: cfg, logger: logger, transport: transport, now: time.Now, fallbackLogged: map[string]time.Time{}}
}

// proxiedRouteKeys maps "METHOD pattern" to the aggregate for every forwardable auth route. It is only a predicate over the route set the
// listener is given; no series is seeded for a route that is not registered.
var proxiedRouteKeys = func() map[string]AuthAggregate {
	out := map[string]AuthAggregate{}
	for _, routes := range []map[string]AuthAggregate{sessionProxyRoutes, routeProxyRoutes, oauthProxyRoutes} {
		for key, aggregate := range routes {
			out[key] = aggregate
		}
	}
	return out
}()

// seedSeries seeds the auth proxy counter for the aggregates that have at least one registered proxied route in routes.
func (p *authProxy) seedSeries(routes []httpapi.Route) {
	registered := map[AuthAggregate]bool{}
	for _, route := range routes {
		if aggregate, ok := proxiedRouteKeys[route.Method+" "+route.Pattern]; ok {
			registered[aggregate] = true
		}
	}
	seedAuthProxySeries(p.cfg, registered)
}

// seedAuthProxySeries records 0 for every label set the proxy can count for the registered aggregates, once, at construction: an OTel
// counter creates a series on its first Add, so without this the first export of a low-traffic series already holds its count and a
// rate/increase query has no earlier sample to subtract. local is always possible; forwarded and upstream_error only for an aggregate
// whose flag is on. Only static values.
func seedAuthProxySeries(cfg AuthProxyConfig, registered map[AuthAggregate]bool) {
	for _, aggregate := range AuthAggregates {
		if !registered[aggregate] {
			continue
		}
		outcomes := []string{outcomeLocal}
		if cfg.Enabled(aggregate) {
			outcomes = []string{outcomeForwarded, outcomeLocal, outcomeUpstreamError}
		}
		for _, outcome := range outcomes {
			authProxyRequests.Add(context.Background(), 0, metric.WithAttributes(
				attribute.String("aggregate", string(aggregate)), attribute.String("outcome", outcome)))
		}
	}
}

// authProxyRequestSeeds are the registered proxied routes whose per-route request series the public listener seeds at 0
// (httpapi.RequestSeed): routes (the set the mux is built from) filtered to the forwardable auth patterns, matched on method AND pattern.
func authProxyRequestSeeds(routes []httpapi.Route) []httpapi.RequestSeed {
	var seeds []httpapi.RequestSeed
	seen := map[string]bool{}
	for _, route := range routes {
		key := route.Method + " " + route.Pattern
		if _, ok := proxiedRouteKeys[key]; ok && !seen[key] {
			seen[key] = true
			seeds = append(seeds, httpapi.RequestSeed{Method: route.Method, Route: route.Pattern})
		}
	}
	sort.Slice(seeds, func(i, j int) bool {
		if seeds[i].Route != seeds[j].Route {
			return seeds[i].Route < seeds[j].Route
		}
		return seeds[i].Method < seeds[j].Method
	})
	return seeds
}

// proxyState is one request's body as the client sent it and the outcome
// the forwarder decided; it travels from the route wrapper to the innermost
// handler through the context.
type proxyState struct {
	body    []byte
	outcome string
}

type proxyStateKey struct{}

// inner is session.Deps.Inner and sso.Deps.Inner: the innermost handler of a
// mapped route forwards when its aggregate's flag is on.
func (p *authProxy) inner(pattern string, local http.Handler) http.Handler {
	aggregate, mapped := patternAggregate[pattern]
	if !mapped || !p.cfg.Enabled(aggregate) {
		return local
	}
	return p.forwarder(aggregate)
}

// forwarder is the innermost handler of a forwarded route: it forwards with the body sessionRoute kept.
func (p *authProxy) forwarder(aggregate AuthAggregate) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state, ok := r.Context().Value(proxyStateKey{}).(*proxyState)
		if !ok {
			// The route wrapper did not run: never fall back to the local handler.
			p.logger.ErrorContext(r.Context(), "auth proxy: forward without the route wrapper", slog.String("aggregate", string(aggregate)))
			policy.WriteInternal(w)
			return
		}
		p.forward(w, r, aggregate, state)
	})
}

// oauthAuthorizeLimit is go-api's limit in front of the forwarded GET /oauth/authorize, per client address: the count
// auth-service allows one OAuth client a minute (auth_svc_oauth_authorize_client).
var oauthAuthorizeLimit = httpapi.Limit{ID: "auth_oauth_authorize_ip", Count: 60, Window: time.Minute}

// maxOAuthProxyBody bounds a POST /oauth/authorize body at auth-service's own bound (maxOAuthBody).
const maxOAuthProxyBody = 16 << 10

// oauthAuthorizeKey is the key of oauthAuthorizeLimit: the client address go-api trusts (clientip).
func oauthAuthorizeKey(r *http.Request) string {
	if address := clientip.FromRequest(r); address != "" {
		return address
	}
	return "unknown"
}

// oauthRoutes are go-api's routes for oauthProxyRoutes while AUTH_PROXY_OAUTH is on (Routes mounts them); off, none.
// The GET is public: go-api's limiter runs, then the forward with the query unchanged. The POST is owner-authenticated
// (ownerAuthenticatedRoutes): go-api refuses a body over maxOAuthProxyBody and a body that is not a form, and forwards
// the rest unread. go-api's impersonation guard runs on the POST but cannot read the auth-service consent bearer, so it
// passes that bearer on; auth-service refuses an impersonating actor at describe, deny and approve.
// On without go-api's rate limit store (a nil limiter admits every request) or the guard's refusal, it builds no route
// and logs one ERROR line; it does not stop the start-up (D6465).
func (p *authProxy) oauthRoutes(limits httpapi.CounterStore) []httpapi.Route {
	if !p.cfg.Enabled(AuthOAuth) {
		return nil
	}
	limiter := httpapi.NewKeyedLimiter(limits, oauthAuthorizeLimit)
	if limiter == nil || p.refuseImpersonating == nil {
		p.logger.Error("AUTH_PROXY_OAUTH is on without go-api's rate limit store or guard: the OAuth authorize routes are not mounted",
			slog.String("flag", AuthProxyFlagEnv(AuthOAuth)), slog.Bool("rate_limit_store", limiter != nil),
			slog.Bool("guard", p.refuseImpersonating != nil))
		return nil
	}
	limited := httpapi.LimitWithDependency(limiter, oauthAuthorizeKey, WriteError)
	decide := p.refuseImpersonating(p.forwarder(AuthOAuth))
	return []httpapi.Route{
		{Method: http.MethodGet, Pattern: "/oauth/authorize", Handler: p.sessionRoute(AuthOAuth, limited(p.forwarder(AuthOAuth))), EmptyBody: true},
		{Method: http.MethodPost, Pattern: "/oauth/authorize", Handler: p.sessionRoute(AuthOAuth, requireForm(decide)), MaxBodyBytes: maxOAuthProxyBody},
	}
}

// requireForm refuses with 415 a body auth-service reads as no form: a Content-Type other than
// application/x-www-form-urlencoded.
func requireForm(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || media != "application/x-www-form-urlencoded" {
			policy.WriteDetail(w, http.StatusUnsupportedMediaType, "Unsupported Media Type", nil)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// wrap puts the counting and body-keeping wrapper on every mapped route.
func (p *authProxy) wrap(routes []httpapi.Route) []httpapi.Route {
	for index := range routes {
		key := routes[index].Method + " " + routes[index].Pattern
		aggregate, ok := sessionProxyRoutes[key]
		if !ok {
			aggregate, ok = routeProxyRoutes[key]
		}
		if !ok {
			aggregate, ok = oauthPairAggregate(routes[index].Method, routes[index].Pattern)
		}
		if !ok {
			continue
		}
		if owner, owned := ownerAuthenticatedRoutes[key]; owned && p.cfg.Enabled(owner) {
			// go-api's guard, validator and limiter are dropped: the forward is the whole route.
			forward := p.inner(routes[index].Pattern, nil)
			if p.refuseImpersonating != nil && key == "POST /api/v1/auth/switch-org" {
				forward = p.refuseImpersonating(forward)
			}
			routes[index].Handler = p.sessionRoute(aggregate, forward)
			continue
		}
		routes[index].Handler = p.sessionRoute(aggregate, routes[index].Handler)
	}
	return routes
}

// sessionRoute keeps the client's body bytes for the innermost forwarder and
// replays them to go-api's own guard, then counts the outcome.
func (p *authProxy) sessionRoute(aggregate AuthAggregate, local http.Handler) http.Handler {
	if !p.cfg.Enabled(aggregate) {
		return countLocal(aggregate, local)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := &proxyState{}
		raw, err := io.ReadAll(r.Body)
		state.body = raw
		// A read error (an over-bound body) replays after the bytes read, so
		// go-api's guard answers it exactly as it does with the flag off.
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(raw), errReader{err}))
		local.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), proxyStateKey{}, state)))
		outcome := state.outcome
		if outcome == "" {
			outcome = outcomeLocal
			p.logLocalAnswer(r, aggregate)
		}
		count(r.Context(), aggregate, outcome)
	})
}

// authProxyFallbackLogEvery is the window of logLocalAnswer: at most one line per route pattern in it.
const authProxyFallbackLogEvery = time.Minute

// logLocalAnswer makes a flag-on request that go-api answered itself loud (its own front checks refused it, or no
// forward ran): one Warn line with the aggregate, the route pattern and the reason, at most once per route pattern and
// window. It carries no path, body, header or token. The counter's outcome=local is the per-request record.
func (p *authProxy) logLocalAnswer(r *http.Request, aggregate AuthAggregate) {
	// The server's mux sets r.Pattern on every route it serves (method and path, or the method-free pattern of a method
	// fallback); a request that reaches here without one still logs a fixed label, never an empty route.
	route := r.Pattern
	if route == "" {
		route = "unmatched"
	}
	now := p.now()
	p.fallbackMu.Lock()
	last, seen := p.fallbackLogged[route]
	if seen && now.Sub(last) < authProxyFallbackLogEvery {
		p.fallbackMu.Unlock()
		return
	}
	p.fallbackLogged[route] = now
	p.fallbackMu.Unlock()
	p.logger.WarnContext(r.Context(), "auth proxy: answered by go-api with the aggregate on",
		slog.String("aggregate", string(aggregate)), slog.String("route", route), slog.String("reason", "not_forwarded"),
		slog.String("window", authProxyFallbackLogEvery.String()))
}

func countLocal(aggregate AuthAggregate, local http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local.ServeHTTP(w, r)
		count(r.Context(), aggregate, outcomeLocal)
	})
}

func count(ctx context.Context, aggregate AuthAggregate, outcome string) {
	authProxyRequests.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(
		attribute.String("aggregate", string(aggregate)), attribute.String("outcome", outcome)))
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) {
	if e.err == nil {
		return 0, io.EOF
	}
	return 0, e.err
}

// forward sends r to auth-service at the same path and writes its answer. A
// failure to get an answer is a refusal in go-api's shape: the request is
// never served by go-api instead.
func (p *authProxy) forward(w http.ResponseWriter, r *http.Request, aggregate AuthAggregate, state *proxyState) {
	ctx, cancel := context.WithTimeout(r.Context(), p.cfg.Timeout)
	defer cancel()
	requestID := httpapi.RequestIDFrom(r.Context())
	target := url.URL{Scheme: p.cfg.Upstream.Scheme, Host: p.cfg.Upstream.Host, Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery}
	var body io.Reader = http.NoBody
	if len(state.body) > 0 {
		body = bytes.NewReader(state.body)
	}
	out, err := http.NewRequestWithContext(ctx, r.Method, target.String(), body)
	if err != nil {
		state.outcome = outcomeUpstreamError
		p.refuse(w, r, aggregate, http.StatusServiceUnavailable, "Authentication service unavailable", "build_request", err, "")
		return
	}
	out.Header = outboundHeader(r.Header)
	if requestID != "" {
		out.Header.Set(httpapi.RequestIDHeader, requestID)
	}
	if address := clientip.FromRequest(r); address != "" {
		out.Header.Set("X-Forwarded-For", address)
		// The proof covers the request id set above: it is the last header written.
		if addr, parseErr := netip.ParseAddr(address); parseErr == nil {
			clientaddr.SetProof(out, p.cfg.ClientAddrKey, time.Now(), addr)
		}
	}
	start := time.Now()
	response, err := p.transport.RoundTrip(out)
	if err != nil {
		authProxyDuration.Record(context.WithoutCancel(r.Context()), time.Since(start).Seconds(),
			metric.WithAttributes(attribute.String("aggregate", string(aggregate))))
		state.outcome = outcomeUpstreamError
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			p.refuse(w, r, aggregate, http.StatusGatewayTimeout, "Authentication service timed out", "timeout", err, "")
			return
		}
		p.refuse(w, r, aggregate, http.StatusServiceUnavailable, "Authentication service unavailable", "unreachable", err, "")
		return
	}
	defer response.Body.Close()
	upstreamID := loggableUpstreamID(response.Header.Get(upstreamRequestIDHeader))
	// The whole answer is read before any byte reaches the client, so an answer
	// cut short or over the bound is a refusal, never a partial body under the
	// upstream's status.
	answer, readErr := io.ReadAll(io.LimitReader(response.Body, maxAuthProxyResponseBytes+1))
	authProxyDuration.Record(context.WithoutCancel(r.Context()), time.Since(start).Seconds(),
		metric.WithAttributes(attribute.String("aggregate", string(aggregate))))
	if readErr == nil && len(answer) > maxAuthProxyResponseBytes {
		readErr = fmt.Errorf("answer exceeds %d bytes", maxAuthProxyResponseBytes)
	}
	if readErr != nil {
		state.outcome = outcomeUpstreamError
		if errors.Is(readErr, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			p.refuse(w, r, aggregate, http.StatusGatewayTimeout, "Authentication service timed out", "timeout", readErr, upstreamID)
			return
		}
		p.refuse(w, r, aggregate, http.StatusBadGateway, "Authentication service unavailable", "incomplete_answer", readErr, upstreamID)
		return
	}
	copyResponseHeader(w.Header(), response.Header)
	if response.StatusCode != http.StatusNoContent && response.StatusCode != http.StatusNotModified {
		w.Header().Set("Content-Length", strconv.Itoa(len(answer)))
	}
	w.WriteHeader(response.StatusCode)
	if _, err := io.Copy(w, bytes.NewReader(answer)); err != nil {
		p.logger.WarnContext(r.Context(), "auth proxy: client went away",
			slog.String("aggregate", string(aggregate)), slog.String("route", r.Pattern),
			slog.String("request_id", httpapi.LoggableRequestID(r.Context())), slog.String("error", err.Error()))
	}
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		// auth-service wrote the route's model; go-api's writer check reads it so.
		policy.MarkModelBody(w)
	}
	state.outcome = outcomeForwarded
	p.logger.InfoContext(r.Context(), "auth proxy forwarded",
		slog.String("aggregate", string(aggregate)), slog.String("route", r.Pattern),
		slog.Int("status", response.StatusCode), slog.String("request_id", httpapi.LoggableRequestID(r.Context())), slog.String("upstream_request_id", upstreamID),
		slog.Duration("duration", time.Since(start)))
}

func (p *authProxy) refuse(w http.ResponseWriter, r *http.Request, aggregate AuthAggregate, status int, detail, reason string, err error, upstreamID string) {
	p.logger.ErrorContext(r.Context(), "auth proxy: upstream failed; refused",
		slog.String("aggregate", string(aggregate)), slog.String("route", r.Pattern),
		slog.String("reason", reason), slog.Int("status", status), slog.String("request_id", httpapi.LoggableRequestID(r.Context())),
		slog.String("upstream_request_id", upstreamID), slog.String("error", upstreamErrorText(err)))
	var extra http.Header
	if status == http.StatusServiceUnavailable {
		extra = http.Header{"Retry-After": {authProxyRetryAfter}}
	}
	policy.WriteDetail(w, status, detail, extra)
}

// authProxyRetryAfter is the Retry-After of a 503 refusal; auth-service's own
// 503s send the same value.
const authProxyRetryAfter = "1"

// upstreamRequestIDPattern is auth-service's request id wire form.
var upstreamRequestIDPattern = regexp.MustCompile(`^req_[A-Za-z0-9_-]{26}$`)

// loggableUpstreamID is auth-service's request id when it has the wire form,
// "invalid" for any other non-empty value.
func loggableUpstreamID(id string) string {
	if id == "" || upstreamRequestIDPattern.MatchString(id) {
		return id
	}
	return "invalid"
}

// upstreamErrorText is err without the request URL a *url.Error carries: the
// URL holds the client's path and query.
func upstreamErrorText(err error) string {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Op + ": " + urlErr.Err.Error()
	}
	return err.Error()
}

// outboundHeader is the client's header minus hop-by-hop fields (including
// those Connection names), client-address claims and the request id, which
// forward sets itself.
func outboundHeader(in http.Header) http.Header {
	out := in.Clone()
	dropHop(out)
	for _, name := range clientAddressHeaders {
		out.Del(name)
	}
	for name := range out {
		canonical := textproto.CanonicalMIMEHeaderKey(name)
		for _, prefix := range clientAddressPrefixes {
			if strings.HasPrefix(canonical, prefix) {
				delete(out, name)
			}
		}
	}
	out.Del(httpapi.RequestIDHeader)
	out.Del("Host")
	return out
}

// copyResponseHeader copies auth-service's answer headers, except hop-by-hop
// fields, its correlation ids, its CORS fields (go-api's own CORS decides),
// and any field go-api's middleware already set on this response.
func copyResponseHeader(dst, src http.Header) {
	src = src.Clone()
	dropHop(src)
	src.Del(upstreamRequestIDHeader)
	src.Del(httpapi.RequestIDHeader)
	preset := map[string]bool{}
	for name := range dst {
		preset[textproto.CanonicalMIMEHeaderKey(name)] = true
	}
	for name, values := range src {
		canonical := textproto.CanonicalMIMEHeaderKey(name)
		if strings.HasPrefix(canonical, "Access-Control-") || preset[canonical] {
			continue
		}
		for _, value := range values {
			dst.Add(canonical, value)
		}
	}
}

func dropHop(header http.Header) {
	for _, field := range header.Values("Connection") {
		for _, name := range strings.Split(field, ",") {
			if name = strings.TrimSpace(name); name != "" {
				header.Del(name)
			}
		}
	}
	for _, name := range hopHeaders {
		header.Del(name)
	}
}

// serviceAccountKeys is the client of auth-service's service account key routes when AUTH_PROXY_SERVICE_ACCOUNT_KEYS
// is on, built from the workload token of cred; nil when off, so the admin key routes answer 503 config_missing. On
// without a usable credential is a start-up error.
func serviceAccountKeys(cfg AuthProxyConfig, cred provisioningCredential) (authprovision.ServiceAccountKeys, error) {
	if !cfg.ServiceAccountKeysOn() {
		return nil, nil
	}
	core, err := authprovision.NewWorkloadCore(cfg.Upstream, cred.workload, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("%s is on: %w", EnvAuthProxyServiceAccountKeys, err)
	}
	return authprovision.NewKeyClient(core), nil
}

// serviceAccounts is the client of auth-service's service account lifecycle routes under the same switch and
// credential as serviceAccountKeys; nil when off, so the admin lifecycle routes are not mounted.
func serviceAccounts(cfg AuthProxyConfig, cred provisioningCredential) (authprovision.ServiceAccounts, error) {
	if !cfg.ServiceAccountKeysOn() {
		return nil, nil
	}
	core, err := authprovision.NewWorkloadCore(cfg.Upstream, cred.workload, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("%s is on: %w", EnvAuthProxyServiceAccountKeys, err)
	}
	return authprovision.NewAccountClient(core), nil
}

// orgProvisioner is the client of auth-service's provisioning routes when
// AUTH_PROXY_ORG_PROVISIONING is on, built from the workload token of cred;
// nil when off, so the member, invite and delete routes never call
// auth-service. On without a usable credential is a start-up error, as for
// orgReactivator.
func orgProvisioner(cfg AuthProxyConfig, cred provisioningCredential) (authprovision.Provisioner, error) {
	if !cfg.OrgProvisioningOn() {
		return nil, nil
	}
	client, err := authprovision.NewWorkload(cfg.Upstream, cred.workload, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("%s is on: %w", EnvAuthProxyOrgProvisioning, err)
	}
	return client, nil
}

// orgDeletionDeprovisioner is the organization delete's auth-service client with AUTH_PROXY_ORG_PROVISIONING off.
// configured is AUTH_PROXY_URL set: an auth-service holds organizations. The client takes the workload token: the
// provisioning or session credential's client when one is built, else one from the workload inputs, read with no
// switch. Missing or invalid inputs never fail the start: a nil client, one WARN line, and each delete logs no_client.
// With the switch on the delete deprovisions through the provisioner and this client is not built.
func orgDeletionDeprovisioner(ctx context.Context, logger *slog.Logger, cfg AuthProxyConfig, provisioner authprovision.Provisioner,
	provisioning provisioningCredential, session sessionCredential, lookup func(string) (string, bool)) (configured bool, client admin.OrgDeprovisioner) {
	if cfg.Upstream == nil {
		return false, nil
	}
	if provisioner != nil {
		return true, nil
	}
	workload := provisioning.workload
	if workload == nil {
		workload = session.workload
	}
	if workload == nil {
		subject, _ := lookup(EnvAuthWorkloadSubjectFile)
		bootstrap, _ := lookup(EnvAuthWorkloadBootstrapFile)
		if strings.TrimSpace(subject) == "" && strings.TrimSpace(bootstrap) == "" {
			logger.WarnContext(ctx, "org deletion: no workload inputs, so a delete cannot deprovision the organization in auth-service",
				slog.String("needs", EnvAuthWorkloadSubjectFile+" or "+EnvAuthWorkloadBootstrapFile))
			return true, nil
		}
		built, err := newWorkloadClient(cfg, lookup, []workloadAsk{{Flag: EnvAuthProxyURL}})
		if err != nil {
			logger.WarnContext(ctx, "org deletion: the workload inputs are invalid, so a delete cannot deprovision the organization in auth-service",
				slog.String("error", err.Error()))
			return true, nil
		}
		workload = built
	}
	built, err := authprovision.NewWorkload(cfg.Upstream, workload, cfg.Timeout)
	if err != nil {
		logger.WarnContext(ctx, "org deletion: no auth-service client, so a delete cannot deprovision the organization",
			slog.String("error", err.Error()))
		return true, nil
	}
	return true, built
}
