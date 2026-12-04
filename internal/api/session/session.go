// Package session serves the Python api's session routes from dho api:
// login, social login, token refresh, validation, logout, /me, the caller's
// organizations and the organization switch (api/auth/routers/login.py,
// oauth.py, refresh.py, session.py). The Python bodies are the spec; every
// response, row and token matches them (TestSessionVenueOracle).
//
// go-api mints and verifies no session token itself (auth-service owns
// sessions); the caller of a protected route is decided by
// internal/api/policy. Passwords, provider tokens and minted tokens never
// reach a log line or an error text.
package session

import (
	"errors"
	envsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"log/slog"
	"net/http"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/audit"
	"github.com/full-chaos/dev-health-ops/internal/api/authmail"
	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/oauthprovider"
	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
)

// Deps are the session routes' dependencies. They hold no token key: go-api
// mints no session token (Issuer asks auth-service) and verifies none on
// logout, which revokes nothing locally.
type Deps struct {
	Pool  *pgxpool.Pool
	Guard *policy.Guard
	Auth  *policy.Authenticator
	// ClickHouse is the api's own ClickHouse login (organization activity); nil means none (no CLICKHOUSE_URI).
	ClickHouse driver.Conn
	// Limits is where the rate limits count: the api's shared counter
	// store (Valkey when configured); nil means an in-process one on Now.
	Limits httpapi.CounterStore
	// Write renders the limits' refusal (httpapi.CodeRateLimited); nil means httpapi.WriteError.
	Write httpapi.ErrorWriter
	OAuth *oauthprovider.Client
	// Getenv reads the social-login client settings and
	// AUTH_AUTO_CREATE_ORG_ON_REGISTER on every request, as the Python
	// routes do (os.environ.get); nil means os.Getenv.
	Getenv func(string) string
	// Mail is the link-mail configuration verification and password reset
	// send with (token secret, APP_BASE_URL, sender); the zero value sends
	// nothing.
	Mail authmail.Config
	// RegisterLimit is AUTH_REGISTER_LIMIT as read at startup; the zero
	// value is its default, 3/hour.
	RegisterLimit httpapi.Limit
	Audit         audit.Writer
	Now           func() time.Time
	NewUUID       func() uuid.UUID
	Logger        *slog.Logger
	// Inner, when set, replaces each route's innermost handler; the guard,
	// validator and rate limiter in front of it stay. nil serves local.
	Inner func(pattern string, local http.Handler) http.Handler
	// Issuer, set when auth-service owns sessions (AUTH_PROXY_SESSIONS),
	// issues every token pair these routes hand out; go-api mints none
	// and writes no refresh_tokens row. nil: the routes that hand out a pair answer 503
	// naming AUTH_PROXY_SESSIONS.
	Issuer sessionissue.Issuer
	// PlatformRoles is how the users reads take is_superuser (AUTH_PLATFORM_ROLES_OWNED).
	PlatformRoles policy.PlatformRoleRead
	// Provision (AUTH_PROXY_ORG_PROVISIONING) sends the invite joins to auth-service; nil joins in go-api.
	Provision authprovision.Provisioner
	// OrgWriter (AUTH_ORG_WRITES_OWNED) stamps the onboarding integration skip in auth-service; nil stamps it here.
	OrgWriter orgreactivate.OrgWriter
}

type handlers struct {
	Deps
	loginLimiter, refreshLimiter, refreshAddrLimiter, validateLimiter *httpapi.KeyedLimiter
	registerLimiter, verifyLimiter, resendLimiter, forgotLimiter      *httpapi.KeyedLimiter
	changePasswordLimiter                                             *httpapi.KeyedLimiter
}

func (d Deps) withDefaults() Deps {
	if d.Getenv == nil {
		d.Getenv = envsecrets.ProcessGetenv
	}
	if d.Audit == nil {
		d.Audit = audit.PGWriter{Now: d.Now}
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.NewUUID == nil {
		d.NewUUID = uuid.New
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	if d.OAuth == nil {
		d.OAuth = oauthprovider.NewClient()
	}
	if d.Limits == nil {
		d.Limits = httpapi.NewMemoryCounters(d.Now)
	}
	if d.Write == nil {
		d.Write = httpapi.WriteError
	}
	if d.RegisterLimit == (httpapi.Limit{}) {
		d.RegisterLimit = DefaultRegisterLimit
	}
	return d
}

// Routes mounts the session, registration, verification, password reset,
// invite and onboarding routes. It returns nothing unless the
// protected-route runtime is configured.
func Routes(deps Deps) []httpapi.Route {
	if deps.Pool == nil || deps.Guard == nil || deps.Auth == nil {
		return nil
	}
	defaults := deps.withDefaults()
	h := handlers{Deps: defaults,
		loginLimiter:          httpapi.NewKeyedLimiter(defaults.Limits, loginLimit),
		refreshLimiter:        httpapi.NewKeyedLimiter(defaults.Limits, refreshLimit),
		refreshAddrLimiter:    httpapi.NewKeyedLimiter(defaults.Limits, refreshAddrLimit),
		validateLimiter:       httpapi.NewKeyedLimiter(defaults.Limits, validateLimit),
		registerLimiter:       httpapi.NewKeyedLimiter(defaults.Limits, defaults.RegisterLimit),
		verifyLimiter:         httpapi.NewKeyedLimiter(defaults.Limits, verifyLimit),
		resendLimiter:         httpapi.NewKeyedLimiter(defaults.Limits, resendLimit),
		forgotLimiter:         httpapi.NewKeyedLimiter(defaults.Limits, forgotLimit),
		changePasswordLimiter: httpapi.NewKeyedLimiter(defaults.Limits, changePasswordLimit),
	}
	guard := h.Guard
	inner := func(pattern string, local http.HandlerFunc) http.Handler {
		if defaults.Inner == nil {
			return h.sessionsOffOr(pattern, local)
		}
		return defaults.Inner(pattern, h.sessionsOffOr(pattern, local))
	}
	return []httpapi.Route{
		{Method: http.MethodPost, Pattern: "/api/v1/auth/login", Handler: guard.BodyFirst(policy.Public,
			httpapi.ValidateThenLimitDependency(validateLogin, h.loginLimiter, forwardedIPKey, h.Write)(inner("/api/v1/auth/login", h.login)))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/social-login", Handler: guard.BodyFirst(policy.Public, inner("/api/v1/auth/social-login", h.socialLogin))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/refresh", Handler: guard.BodyFirst(policy.Public,
			httpapi.ValidateThenLimitDependency(validateRefresh, h.refreshLimiter, refreshTokenKey, retryAfterOnLimit(refreshLimit, h.Write))(
				httpapi.LimitWithDependency(h.refreshAddrLimiter, addrBucketKey, retryAfterOnLimit(refreshAddrLimit, h.Write))(inner("/api/v1/auth/refresh", h.refreshNotLocal))))},
		{Method: http.MethodGet, Pattern: "/api/v1/auth/me", Handler: guard.Wrap(policy.Authenticated, inner("/api/v1/auth/me", h.me))},
		{Method: http.MethodGet, Pattern: "/api/v1/auth/me/organizations", Handler: guard.Wrap(policy.Authenticated, inner("/api/v1/auth/me/organizations", h.myOrganizations))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/switch-org", Handler: guard.BodyFirst(policy.Authenticated, guard.RefuseImpersonation(inner("/api/v1/auth/switch-org", h.switchOrg)))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/validate", Handler: guard.BodyFirst(policy.Public,
			httpapi.ValidateThenLimitDependency(h.validateTokenBody, h.validateLimiter, validateLimitKey, h.Write)(inner("/api/v1/auth/validate", h.validate)))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/logout", Handler: guard.BodyFirst(policy.Public, inner("/api/v1/auth/logout", h.logout))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/register", Handler: guard.BodyFirst(policy.Public,
			httpapi.ValidateThenLimitDependency(validateRegister, h.registerLimiter, forwardedIPKey, h.Write)(inner("/api/v1/auth/register", h.register)))},
		{Method: http.MethodGet, Pattern: "/api/v1/auth/verify", Handler: guard.Wrap(policy.Public,
			httpapi.ValidateThenLimitDependency(validateVerify, h.verifyLimiter, queryAuthKey, h.Write)(inner("/api/v1/auth/verify", h.verify)))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/resend-verification", Handler: guard.BodyFirst(policy.Public,
			httpapi.ValidateThenLimitDependency(validateEmailBody, h.resendLimiter, bodyAuthKey, h.Write)(httpapi.LimitWithDependency(httpapi.NewKeyedLimiter(defaults.Limits, resendAddrLimit), addrBucketKey, h.Write)(inner("/api/v1/auth/resend-verification", h.resendVerification))))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/forgot-password", Handler: guard.BodyFirst(policy.Public,
			httpapi.ValidateThenLimitDependency(validateEmailBody, h.forgotLimiter, bodyAuthKey, h.Write)(httpapi.LimitWithDependency(httpapi.NewKeyedLimiter(defaults.Limits, forgotAddrLimit), addrBucketKey, h.Write)(inner("/api/v1/auth/forgot-password", h.forgotPassword))))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/reset-password", Handler: guard.BodyFirst(policy.Public, inner("/api/v1/auth/reset-password", h.resetPassword))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/change-password", Handler: guard.BodyFirst(policy.Authenticated,
			httpapi.ValidateThenLimitDependency(validateChangePassword, h.changePasswordLimiter, changePasswordKey, h.Write)(inner("/api/v1/auth/change-password", h.changePassword)))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/accept-invite", Handler: guard.BodyFirst(policy.Authenticated, inner("/api/v1/auth/accept-invite", h.acceptInviteRoute))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/onboard", Handler: guard.BodyFirst(policy.Authenticated, inner("/api/v1/auth/onboard", h.onboard))},
		{Method: http.MethodGet, Pattern: "/api/v1/auth/onboarding/state", Handler: guard.Wrap(policy.Authenticated, inner("/api/v1/auth/onboarding/state", h.onboardingStateRoute))},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/onboarding/skip-integration", Handler: guard.Wrap(policy.Authenticated, inner("/api/v1/auth/onboarding/skip-integration", h.skipIntegration))},
	}
}

// fail logs a failure with its step and writes the Python api's bare 500.
// err must never carry a credential.
func (h handlers) fail(w http.ResponseWriter, r *http.Request, step string, err error) {
	attrs := []any{slog.String("path", r.Pattern), slog.String("step", step)}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	h.Logger.ErrorContext(r.Context(), "api session route failed", attrs...)
	if errors.Is(err, sessionissue.ErrUnavailable) {
		refuse(w, http.StatusServiceUnavailable, sessionissue.UnavailableText)
		return
	}
	policy.WriteInternal(w)
}

// refuse writes {"detail": {"message": message}} with status.
func refuse(w http.ResponseWriter, status int, message string) {
	policy.WriteDetail(w, status, policy.ErrorDetail(message), nil)
}

// refuseReason writes {"detail": {"message": message, "reason": reason}} with status: a federated sign-in refusal
// with its reason from social.RefusalReason, the same bytes auth-service answers.
func refuseReason(w http.ResponseWriter, status int, message, reason string) {
	detail := policy.ErrorDetail(message)
	detail.Set("reason", reason)
	policy.WriteDetail(w, status, detail, nil)
}
