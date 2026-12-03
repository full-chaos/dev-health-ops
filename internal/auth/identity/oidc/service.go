package oidc

import (
	"context"
	"errors"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/auth/emaildomain"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	gooidc "github.com/coreos/go-oidc/v3/oidc"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/oauth2"

	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity/ssoaudit"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// ProviderKind is the go-api users.auth_provider value of an OIDC account.
const ProviderKind = "oidc"

// AMR is the authentication method of a federated sign-in.
var AMR = []string{"fed"}

// ExternalKey is the identity an IdP asserts. For per-organization SSO the
// provider is the sso_providers row id, not a kind: two organizations may
// configure the same issuer with their own clients, and a subject consented
// through one row never resolves through another.
type ExternalKey struct {
	Issuer   string
	Provider string
	Subject  string
}

// Principal is the account an identity resolves to. Email is the address
// stored for the account, never an IdP claim.
type Principal struct {
	ID     uuid.UUID
	Email  string
	Active bool
	// ServiceProvider is a principal of the service provider: it never signs in.
	ServiceProvider bool
}

// LegacyMatch scopes the fallback to accounts go-api signed in before the
// identity store existed: exactly one public.users row, across all
// organizations, with this auth_provider and the subject as auth_provider_id,
// and that account a member of MembershipOrg. No row is a miss.
type LegacyMatch struct {
	AuthProvider  string
	MembershipOrg uuid.UUID
}

// FederatedAccount is a new account created from an IdP sign-in. RequestID is
// the server-minted audit request id, nil when there is none.
type FederatedAccount struct {
	Key      ExternalKey
	Email    string
	FullName string
	// LegacyFullName is the public.users full_name: nil is NULL.
	LegacyFullName *string
	RequestID      *string
	// LegacyProvider is the users.auth_provider value the new row carries.
	LegacyProvider string
}

// IdentityStore is the identity store as this flow uses it.
//
// IdentityBySubject looks the key up, then the legacy fallback; on a fallback
// hit the store links the key to that account under audit. A miss is
// ErrIdentityNotFound; more than one legacy match is ErrIdentityAmbiguous; one
// outside the provider organization is ErrNotOrgMember. EmailInUse normalizes the address and reports whether
// any account holds it; it is used only to refuse, never to select. A bad
// address is ErrInvalidEmail. ProvisionFederated creates the principal, its
// user and the identity under audit; while new accounts are off it returns
// ErrSignupNotAvailable, and a race with another account is
// ErrIdentityConflict.
type IdentityStore interface {
	IdentityBySubject(ctx context.Context, key ExternalKey, legacy LegacyMatch) (Principal, error)
	EmailInUse(ctx context.Context, email string) (bool, error)
	ProvisionFederated(ctx context.Context, account FederatedAccount) (Principal, error)
}

// MembershipReader reads a principal's role in an organization.
type MembershipReader interface {
	Role(ctx context.Context, principalID, orgID uuid.UUID) (role string, found bool, err error)
}

// MembershipJIT is the seam that turns JIT membership on. JoinAndIssue adds the
// principal to the provider's organization as req.Role and issues the session
// in that organization, in one transaction: a failure writes nothing. The
// auth-service runtime leaves it nil, so a sign-in without a membership is
// refused.
type MembershipJIT interface {
	JoinAndIssue(ctx context.Context, principalID, orgID uuid.UUID, req SessionRequest) (Tokens, error)
	// ProvisionJoinAndIssue creates the account, adds it to orgID as req.Role
	// and issues the session in orgID, in one transaction. req.PrincipalID is
	// unset: the new account's id is returned.
	ProvisionJoinAndIssue(ctx context.Context, account FederatedAccount, orgID uuid.UUID, req SessionRequest) (Principal, Tokens, error)
}

// Entitlements decides whether an organization may use SSO.
type Entitlements interface {
	SSOAllowed(ctx context.Context, orgID uuid.UUID) (bool, error)
	// DeniedDetail is the 402 body detail.
	DeniedDetail() any
}

// SessionRequest asks for a session after a successful sign-in.
type SessionRequest struct {
	PrincipalID uuid.UUID
	OrgID       *uuid.UUID
	Role        string
	AMR         []string
}

// Tokens is what the caller receives.
type Tokens struct {
	AccessToken  string
	RefreshToken string
	ExpiresIn    int64
	// SessionAccessToken is auth-service's session-route token under the eddsa
	// access token class, empty under hs256_compat.
	SessionAccessToken string
}

// SessionIssuer creates the session and mints its tokens. Preflight reports
// whether tokens can be minted now; a callback calls it before its first
// write and answers 503 with nothing written when it fails.
type SessionIssuer interface {
	Issue(ctx context.Context, req SessionRequest) (Tokens, error)
	Preflight(ctx context.Context) error
}

// Config builds a Service.
type Config struct {
	Providers     ProviderSource
	Flows         FlowStore
	Identities    IdentityStore
	Memberships   MembershipReader
	MembershipJIT MembershipJIT
	Entitlements  Entitlements
	Sessions      SessionIssuer
	Secrets       SecretDecrypter
	// StateSecret derives the state key (HKDF); it must be non-empty.
	StateSecret contracts.SecretString
	// AppBaseURL builds the default redirect URI: <AppBaseURL>/oidc/<id>/callback.
	AppBaseURL string
	// HTTPClient reaches the IdP and the OAuth providers; nil means the
	// SSRF-guarded clients (defaultIdPClient for the OIDC calls,
	// defaultHTTPClient for the social OAuth calls).
	HTTPClient *http.Client
	// OAuthEndpoints are the OAuth providers' public URLs; nil means
	// DefaultOAuthEndpoints. A self-hosted GitLab row's base_url overrides
	// the GitLab base.
	OAuthEndpoints *OAuthEndpoints
	// DenialAudit writes go-api's audit_logs row of an OAuth domain refusal
	// (stage domain_check) before the refusal answers; nil writes none.
	DenialAudit DenialAudit
	// ProviderFailure records an OAuth provider error (the token exchange or
	// the profile fetch failing: go-api's recordSSOFailure) before the
	// refusal answers; nil records none.
	ProviderFailure ssoaudit.ProviderFailure
	// SignInRecord writes go-api's success record (finishSSOLogin) of an OIDC or
	// OAuth sign-in once its session exists, before any token leaves.
	SignInRecord ssoaudit.SignInRecord
	Now          func() time.Time
	Logger       *slog.Logger
	Meter        metric.Meter
}

// Service runs the OIDC flow.
type Service struct {
	cfg Config
	// oidcClient makes the OIDC calls: cfg.HTTPClient when the caller set one.
	oidcClient *http.Client
	outcomes   metric.Int64Counter
}

// New validates the configuration.
func New(cfg Config) (*Service, error) {
	switch {
	case cfg.Providers == nil, cfg.Flows == nil, cfg.Identities == nil, cfg.Memberships == nil,
		cfg.Entitlements == nil, cfg.Sessions == nil, cfg.SignInRecord == nil:
		return nil, errors.New("oidc: a required dependency is missing")
	case cfg.StateSecret.Reveal() == "":
		return nil, errors.New("oidc: no state secret")
	}
	oidcClient := cfg.HTTPClient
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = defaultHTTPClient()
		oidcClient = defaultIdPClient()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	meter := cfg.Meter
	if meter == nil {
		meter = otel.Meter("github.com/full-chaos/dev-health-ops/internal/auth/identity/oidc")
	}
	counter, err := meter.Int64Counter("auth.oidc.outcomes",
		metric.WithDescription("OIDC SSO authorize and callback outcomes by route, outcome and reason code."))
	if err != nil {
		return nil, err
	}
	return &Service{cfg: cfg, oidcClient: oidcClient, outcomes: counter}, nil
}

// AuthorizeResult is the authorize response and the browser-binding cookie.
type AuthorizeResult struct {
	AuthorizationURL string
	State            string
	Cookie           *http.Cookie
}

func callbackPath(providerID uuid.UUID) string {
	return "/api/v1/auth/oidc/" + providerID.String() + "/callback"
}

func loginNonceCookieName(flowID string) string { return "dho_oidc_login_nonce_" + flowID }

// admit reads the provider row once and runs the provider checks on it in
// go-api's order, before the stored config or any request body is decoded:
// 404 for an unknown provider, 402 for an organization without the sso_saml
// entitlement, 400 for another protocol or an inactive provider. The flow
// then decodes this same row, never a second read.
func (s *Service) admit(ctx context.Context, providerID uuid.UUID, spec protocolSpec) (StoredProvider, *Error) {
	row, err := s.cfg.Providers.ProviderRow(ctx, providerID)
	if errors.Is(err, ErrProviderNotFound) {
		return StoredProvider{}, deny(http.StatusNotFound, ReasonMalformed, spec.notFound)
	}
	if err != nil {
		return StoredProvider{}, internal(ReasonStoreUnavailable, err)
	}
	selected(ctx, row.ID)
	if failure := s.entitled(ctx, row.OrgID); failure != nil {
		return StoredProvider{}, failure
	}
	if failure := spec.check(row); failure != nil {
		return StoredProvider{}, failure
	}
	return row, nil
}

// decodeAdmitted decodes an admitted row; a stored column the flow cannot
// read is a 500.
func decodeAdmitted(stored StoredProvider) (Provider, *Error) {
	row, err := decodeProvider(stored)
	if err != nil {
		return Provider{}, internal(ReasonDependency, err)
	}
	return row, nil
}

// entitled is the sso_saml entitlement gate for an organization (402).
func (s *Service) entitled(ctx context.Context, orgID uuid.UUID) *Error {
	allowed, err := s.cfg.Entitlements.SSOAllowed(ctx, orgID)
	if err != nil {
		s.cfg.Logger.ErrorContext(ctx, "auth oidc: entitlement check failed; denying", "org_id", orgID.String(),
			logging.ErrorAttr(err))
	}
	if !allowed {
		return deny(http.StatusPaymentRequired, ReasonNotEntitled, s.cfg.Entitlements.DeniedDetail())
	}
	return nil
}

// protocolSpec is what differs between the OIDC and the OAuth routes in the
// shared provider checks.
type protocolSpec struct {
	accepts                           func(protocol string) bool
	notFound, wrongProtocol, inactive string
}

var oidcSpec = protocolSpec{
	accepts:  func(p string) bool { return p == protocolOIDC },
	notFound: detailProviderAbsent, wrongProtocol: "Provider is not OIDC", inactive: "SSO provider is not active",
}

// check is the protocol and status part of the provider checks.
func (spec protocolSpec) check(row StoredProvider) *Error {
	if !spec.accepts(row.Protocol) {
		return deny(http.StatusBadRequest, ReasonMalformed, spec.wrongProtocol)
	}
	if row.Status != "active" {
		return deny(http.StatusBadRequest, ReasonMalformed, spec.inactive)
	}
	return nil
}

// Authorize starts a flow: a sealed single-use state, PKCE S256 always, and a
// per-flow login-nonce cookie that binds the state to this browser.
func (s *Service) Authorize(ctx context.Context, providerID uuid.UUID, redirectURI string) (AuthorizeResult, error) {
	row, failure := s.admit(ctx, providerID, oidcSpec)
	if failure != nil {
		s.refused(ctx, routeAuthorize, providerID, failure)
		return AuthorizeResult{}, failure
	}
	return s.authorizeAdmitted(ctx, row, redirectURI)
}

// authorizeAdmitted is Authorize for a row admit already checked.
func (s *Service) authorizeAdmitted(ctx context.Context, admitted StoredProvider, redirectURI string) (AuthorizeResult, error) {
	result, failure := s.authorize(ctx, admitted, redirectURI)
	if failure != nil {
		s.refused(ctx, routeAuthorize, admitted.ID, failure)
		return AuthorizeResult{}, failure
	}
	s.succeeded(ctx, routeAuthorize, admitted.ID)
	return result, nil
}

func (s *Service) authorize(ctx context.Context, admitted StoredProvider, redirectURI string) (AuthorizeResult, *Error) {
	row, failure := decodeAdmitted(admitted)
	if failure != nil {
		return AuthorizeResult{}, failure
	}
	redirect := strings.TrimRight(s.cfg.AppBaseURL, "/") + "/oidc/" + row.ID.String() + "/callback"
	if redirectURI != "" {
		if err := validateHTTPSOrLoopback(redirectURI); err != nil {
			return AuthorizeResult{}, deny(http.StatusBadRequest, ReasonMalformed, "redirect_uri "+err.Error())
		}
		redirect = redirectURI
	}
	endpoint := row.Config.AuthorizationEndpoint
	if endpoint == "" {
		endpoint = row.Config.Issuer + "/authorize"
	}
	if err := requireHTTPSEndpoint(endpointAuthorization, endpoint); err != nil {
		s.logEndpointRefusal(ctx, row.ID, err)
		return AuthorizeResult{}, authFailed(ReasonMalformed, err)
	}
	nonce, err := randomURLSafe(32)
	if err != nil {
		return AuthorizeResult{}, internal(ReasonDependency, err)
	}
	verifier, err := randomURLSafe(64)
	if err != nil {
		return AuthorizeResult{}, internal(ReasonDependency, err)
	}
	loginNonce, err := randomURLSafe(32)
	if err != nil {
		return AuthorizeResult{}, internal(ReasonDependency, err)
	}
	now := s.cfg.Now()
	token, state, err := sealState(s.cfg.StateSecret.Reveal(), flowState{
		ProviderID: row.ID.String(), OrgID: row.OrgID.String(), Nonce: nonce, CodeVerifier: verifier,
		RedirectURI: redirect, NonceHash: hashLoginNonce(loginNonce),
	}, now)
	if err != nil {
		return AuthorizeResult{}, internal(ReasonDependency, err)
	}
	if err := s.cfg.Flows.Begin(ctx, Flow{Hash: flowHash(state.ID), Protocol: protocolOIDC, ProviderID: row.ID,
		ExpiresAt: time.Unix(state.ExpiresAt, 0)}); err != nil {
		return AuthorizeResult{}, internal(ReasonStoreUnavailable, err)
	}
	params := url.Values{
		"response_type": {"code"}, "client_id": {row.Config.ClientID}, "redirect_uri": {redirect},
		"scope": {strings.Join(row.Config.Scopes, " ")}, "state": {token}, "nonce": {nonce},
		"code_challenge": {pkceChallenge(verifier)}, "code_challenge_method": {"S256"},
	}
	cookie := &http.Cookie{
		Name: loginNonceCookieName(state.ID), Value: loginNonce, Path: callbackPath(row.ID),
		MaxAge: int(stateTTL / time.Second), HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode,
	}
	return AuthorizeResult{AuthorizationURL: endpoint + "?" + params.Encode(), State: token, Cookie: cookie}, nil
}

// CallbackInput is the callback request. RequestID is the server-minted audit
// request id (never the client's X-Request-ID); nil when there is none.
type CallbackInput struct {
	Code      string
	State     string
	RequestID *string
	// Cookie returns the request cookie with this name.
	Cookie func(name string) (string, bool)
}

// Login is a successful callback. Every field comes from stored state: the
// account, its stored email and its membership.
type Login struct {
	PrincipalID uuid.UUID
	Email       string
	OrgID       *uuid.UUID
	Role        string
	Tokens      Tokens
}

// Callback completes a flow. The returned cookie, when non-nil, clears the
// flow's login-nonce cookie and must be sent on success and failure alike.
func (s *Service) Callback(ctx context.Context, providerID uuid.UUID, in CallbackInput) (Login, *http.Cookie, error) {
	row, failure := s.admit(ctx, providerID, oidcSpec)
	if failure != nil {
		s.refused(ctx, routeCallback, providerID, failure)
		return Login{}, nil, failure
	}
	return s.callbackAdmitted(ctx, row, in)
}

// callbackAdmitted is Callback for a row admit already checked.
func (s *Service) callbackAdmitted(ctx context.Context, admitted StoredProvider, in CallbackInput) (Login, *http.Cookie, error) {
	login, clear, failure := s.callback(ctx, admitted, in)
	if failure != nil {
		s.refused(ctx, routeCallback, admitted.ID, failure)
		return Login{}, clear, failure
	}
	s.succeeded(ctx, routeCallback, admitted.ID)
	return login, clear, nil
}

const (
	routeAuthorize = "authorize"
	routeCallback  = "callback"
	outcomeSuccess = "success"
)

// record counts one outcome. Only succeeded and refused call it, so every
// outcome of every route is counted and logged exactly once. It marks the
// request's outcomeMark, so a panic after this point is not counted again.
func (s *Service) record(ctx context.Context, route, outcome string, reason Reason) {
	if mark, ok := ctx.Value(outcomeMarkKey{}).(*outcomeMark); ok {
		mark.recorded = true
	}
	s.outcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("route", route),
		attribute.String("outcome", outcome), attribute.String("reason", string(reason))))
}

// succeeded counts a success and writes its one log line, which names no
// account.
func (s *Service) succeeded(ctx context.Context, route string, providerID uuid.UUID) {
	s.record(ctx, route, outcomeSuccess, ReasonAccepted)
	attrs := []any{"route", route, "outcome", outcomeSuccess, "reason", string(ReasonAccepted),
		"provider_id", providerID.String(), "request_id", requestid.Wire(ctx)}
	s.cfg.Logger.InfoContext(ctx, "auth oidc: request succeeded", attrs...)
}

// refused counts a refusal and writes its one log line.
func (s *Service) refused(ctx context.Context, route string, providerID uuid.UUID, failure *Error) {
	outcome, level := "denied", slog.LevelWarn
	if failure.Status >= http.StatusInternalServerError {
		outcome, level = "error", slog.LevelError
	}
	s.record(ctx, route, outcome, failure.Reason)
	attrs := []any{"route", route, "outcome", outcome, "reason", string(failure.Reason),
		"provider_id", providerID.String(), "status", failure.Status, "request_id", requestid.Wire(ctx)}
	if failure.err != nil {
		attrs = append(attrs, logging.ErrorAttr(failure.err))
	}
	s.cfg.Logger.Log(ctx, level, "auth oidc: request refused", attrs...)
}

func (s *Service) callback(ctx context.Context, admitted StoredProvider, in CallbackInput) (Login, *http.Cookie, *Error) {
	row, failure := decodeAdmitted(admitted)
	if failure != nil {
		return Login{}, nil, failure
	}
	if in.Code == "" {
		return Login{}, nil, authFailed(ReasonMalformed, errors.New("empty code"))
	}
	now := s.cfg.Now()
	state, err := openState(s.cfg.StateSecret.Reveal(), in.State, row.ID.String(), now)
	if errors.Is(err, errStateExpired) {
		return Login{}, nil, authFailed(ReasonExpired, err)
	}
	if err != nil || state.OrgID != row.OrgID.String() {
		return Login{}, nil, authFailed(ReasonMalformed, errStateInvalid)
	}
	path := callbackPath(row.ID)
	clear := &http.Cookie{Name: loginNonceCookieName(state.ID), Value: "", Path: path, MaxAge: -1,
		HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode}
	cookie := ""
	if in.Cookie != nil {
		cookie, _ = in.Cookie(loginNonceCookieName(state.ID))
	}
	if cookie == "" || !constantTimeEqual(hashLoginNonce(cookie), state.NonceHash) {
		return Login{}, clear, authFailed(ReasonMalformed, errors.New("login nonce cookie missing or wrong"))
	}
	// No clearing cookie: the flow is not consumed, so the same callback can
	// be retried.
	if err := s.cfg.Sessions.Preflight(ctx); err != nil {
		return Login{}, nil, unavailable(err)
	}
	consumed, err := s.cfg.Flows.Consume(ctx, flowHash(state.ID), protocolOIDC, row.ID, now)
	if err != nil {
		return Login{}, clear, internal(ReasonStoreUnavailable, err)
	}
	if !consumed {
		return Login{}, clear, authFailed(ReasonReplayed, errors.New("flow already used or unknown"))
	}

	claims, failure := s.exchangeAndValidate(ctx, row, state, in.Code)
	if failure != nil {
		return Login{}, clear, failure
	}
	login, failure := s.resolve(ctx, row, claims, in.RequestID)
	if failure != nil {
		return Login{}, clear, failure
	}
	if failure := s.recordSignIn(ctx, row, login); failure != nil {
		return Login{}, clear, failure
	}
	return login, clear, nil
}

// recordSignIn writes the success record of a sign-in whose session exists. A write error is the 500: the tokens are
// withheld and the session stays undelivered, as on go-api's path.
func (s *Service) recordSignIn(ctx context.Context, row Provider, login Login) *Error {
	if err := s.cfg.SignInRecord.Succeeded(ctx, ssoaudit.Success{OrgID: row.OrgID, ProviderID: row.ID,
		PrincipalID: login.PrincipalID, Protocol: row.Protocol}); err != nil {
		return internal(ReasonStoreUnavailable, err)
	}
	return nil
}

type validated struct {
	key     ExternalKey
	profile profile
	// legacyAuthProvider is the go-api users.auth_provider value of an account
	// this login created before the identity store: "oidc", or the OAuth type.
	legacyAuthProvider string
}

func (s *Service) exchangeAndValidate(ctx context.Context, row Provider, state flowState, code string) (validated, *Error) {
	meta, err := resolveMetadata(ctx, s.oidcClient, row.Config)
	if err != nil {
		s.logEndpointRefusal(ctx, row.ID, err)
		return validated{}, s.recordedIfGoAPIRecords(ctx, row, err, authFailed(ReasonDependency, err))
	}
	if meta.Issuer == "" || row.Config.ClientID == "" || meta.JWKSURI == "" {
		return validated{}, s.recordedProviderFailure(ctx, row, ProviderKind, stageNone, msgOIDCConfig,
			authFailed(ReasonMalformed, errors.New("provider configuration missing issuer, client_id or jwks_uri")))
	}
	oauthCfg := oauth2.Config{
		ClientID: row.Config.ClientID, ClientSecret: clientSecret(s.cfg.Secrets, row.EncryptedSecrets),
		RedirectURL: state.RedirectURI,
		Endpoint:    oauth2.Endpoint{TokenURL: meta.TokenEndpoint, AuthStyle: oauth2.AuthStyleInParams},
	}
	token, err := exchangeCode(ctx, s.oidcClient, oauthCfg, code, state.CodeVerifier)
	if err != nil {
		return validated{}, s.recordedProviderFailure(ctx, row, ProviderKind, stageNone, msgOIDCExchange, authFailed(ReasonDependency, err))
	}
	rawIDToken, _ := token.Extra("id_token").(string)
	if text := missingTokenText(token.AccessToken, rawIDToken); text != "" {
		return validated{}, s.recordedProviderFailure(ctx, row, ProviderKind, stageNone, text,
			authFailed(ReasonMalformed, errors.New("token response missing access_token or id_token")))
	}
	keys := gooidc.NewRemoteKeySet(gooidc.ClientContext(ctx, s.oidcClient), meta.JWKSURI)
	claims, err := verifyIDToken(ctx, keys, rawIDToken, claimRules{
		Issuer: meta.Issuer, ClientID: row.Config.ClientID, Nonce: state.Nonce, Now: s.cfg.Now(),
	})
	if err != nil {
		return validated{}, s.recordedIfGoAPIRecords(ctx, row, err, authFailed(reasonOf(err), err))
	}
	var userinfo map[string]any
	if meta.UserinfoEndpoint != "" {
		if userinfo, err = fetchUserinfo(ctx, s.oidcClient, meta.UserinfoEndpoint, token.AccessToken); err != nil {
			return validated{}, s.recordedIfGoAPIRecords(ctx, row, err, authFailed(ReasonDependency, err))
		}
		if sub, _ := userinfo["sub"].(string); sub != claims.Subject {
			return validated{}, authFailed(ReasonMalformed, errors.New("userinfo subject differs from the ID token subject"))
		}
	}
	return validated{
		key:                ExternalKey{Issuer: claims.Issuer, Provider: row.ID.String(), Subject: claims.Subject},
		profile:            readProfile(mergeClaims(userinfo, claims.All), row.Config.ClaimMapping),
		legacyAuthProvider: ProviderKind,
	}, nil
}

// resolve turns a validated identity into a session. Before the key is
// looked up, the asserted e-mail must be usable, present and allowed by the
// provider's domain list, linked or not (go-api oidc.go). The key decides the
// account. On a miss the e-mail must also be verified and held by no account;
// then a new account is created only if the provider and the identity store
// both allow it.
func (s *Service) resolve(ctx context.Context, row Provider, v validated, requestID *string) (Login, *Error) {
	if failure := refuseUnusableEmail(v.profile.Email); failure != nil {
		return Login{}, failure
	}
	if failure := checkProviderEmail(row, v.profile.Email); failure != nil {
		if v.profile.Email == "" && !strings.HasPrefix(row.Protocol, "oauth_") {
			return Login{}, s.recordedProviderFailure(ctx, row, ProviderKind, stageNone, msgClaimsNoEmail, failure)
		}
		if failure.Reason == ReasonDomainNotAllowed && strings.HasPrefix(row.Protocol, "oauth_") {
			if f := s.auditDenial(ctx, row, "domain_check",
				fmt.Sprintf("Email domain '%s' is not allowed for this provider", emailDomain(v.profile.Email))); f != nil {
				return Login{}, f
			}
		}
		return Login{}, failure
	}
	principal, err := s.cfg.Identities.IdentityBySubject(ctx, v.key, LegacyMatch{AuthProvider: v.legacyAuthProvider, MembershipOrg: row.OrgID})
	switch {
	case err == nil:
	case errors.Is(err, ErrInvalidKey):
		return Login{}, authFailed(ReasonMalformed, err)
	case errors.Is(err, ErrIdentityAmbiguous):
		return Login{}, ambiguousIdentity()
	case errors.Is(err, ErrNotOrgMember):
		return Login{}, notMember(row)
	case errors.Is(err, ErrIdentityNotFound):
		return s.newAccount(ctx, row, v, requestID)
	default:
		return Login{}, internal(ReasonStoreUnavailable, err)
	}
	if !principal.Active || principal.ServiceProvider {
		return Login{}, deny(http.StatusForbidden, ReasonPrincipalDeactivated, "User account is disabled")
	}

	role, found, err := s.cfg.Memberships.Role(ctx, principal.ID, row.OrgID)
	if err != nil {
		return Login{}, internal(ReasonStoreUnavailable, err)
	}
	if role == "" {
		role = "member"
	}
	org := row.OrgID
	req := SessionRequest{PrincipalID: principal.ID, OrgID: &org, Role: role, AMR: AMR}
	var tokens Tokens
	switch {
	case found:
		tokens, err = s.cfg.Sessions.Issue(ctx, req)
	case s.cfg.MembershipJIT != nil && row.AutoProvision:
		var joined bool
		if req.Role, joined = s.signInRole(ctx, row); !joined {
			return Login{}, notMember(row)
		}
		tokens, err = s.cfg.MembershipJIT.JoinAndIssue(ctx, principal.ID, org, req)
		if errors.Is(err, identity.ErrAlreadyMember) {
			if req.Role, _, err = s.cfg.Memberships.Role(ctx, principal.ID, org); err == nil {
				tokens, err = s.cfg.Sessions.Issue(ctx, req)
			}
		}
	default:
		return Login{}, notMember(row)
	}
	switch {
	case err == nil:
	case errors.Is(err, ErrSessionUnavailable):
		return Login{}, unavailable(err)
	case errors.Is(err, ErrSignupNotAvailable):
		return Login{}, deny(http.StatusForbidden, ReasonSignupUnavailable, "Sign-up through this provider is not available")
	case errors.Is(err, ErrNotOrgMember):
		return Login{}, notMember(row)
	case errors.Is(err, ErrPrincipalDisabled):
		return Login{}, deny(http.StatusForbidden, ReasonPrincipalDeactivated, "User account is disabled")
	default:
		return Login{}, internal(ReasonStoreUnavailable, err)
	}
	return Login{PrincipalID: principal.ID, Email: principal.Email, OrgID: &org, Role: req.Role, Tokens: tokens}, nil
}

// signInRole is the provider row's role for a join; owner or an unknown value is
// refused before any write.
func (s *Service) signInRole(ctx context.Context, row Provider) (string, bool) {
	role, ok := identity.SignInRole(row.DefaultRole)
	if !ok {
		s.cfg.Logger.WarnContext(ctx, "auth oidc: sign-in join refused", "branch", "default_role_not_granted", "provider_id", row.ID)
	}
	return role, ok
}

// refuseUnusableEmail answers an address the shared provider email rule refuses with go-api's 400
// (internal/api/sso invalidProviderEmailDetail), before any identity lookup; the answer names no value.
func refuseUnusableEmail(email string) *Error {
	if identity.RefuseProviderEmail(email) == nil {
		return nil
	}
	return deny(http.StatusBadRequest, ReasonMalformed,
		map[string]any{"message": "The identity provider returned an unusable email address", "reason": "invalid_provider_email"})
}

// notMember keeps OAuth's earlier plain detail; OIDC answers go-api's structured detail.
func notMember(row Provider) *Error {
	if strings.HasPrefix(row.Protocol, "oauth_") {
		return deny(http.StatusForbidden, ReasonMembershipRequired,
			"This account is not a member of the provider's organization.")
	}
	return deny(http.StatusForbidden, ReasonMembershipRequired,
		map[string]any{"message": identity.MembershipRequiredMessage, "reason": string(ReasonMembershipRequired)})
}

// newAccount runs the e-mail checks. With JIT off it then refuses, writing
// nothing. With JIT on, a row with no domain list refuses as auto-provisioning
// off; otherwise one JIT step creates the account, joins it to the provider's
// organization and issues the session together.
func (s *Service) newAccount(ctx context.Context, row Provider, v validated, requestID *string) (Login, *Error) {
	if failure := s.checkNewAccount(ctx, row, v); failure != nil {
		return Login{}, failure
	}
	if s.cfg.MembershipJIT == nil {
		return Login{}, notMember(row)
	}
	// An asserted email is the org's IdP's word: only a domain the row lists can make an account.
	if len(row.AllowedDomains) == 0 {
		return Login{}, s.provisioningOff(ctx, row)
	}
	role, ok := s.signInRole(ctx, row)
	if !ok {
		return Login{}, notMember(row)
	}
	p := v.profile
	org := row.OrgID
	req := SessionRequest{OrgID: &org, Role: role, AMR: AMR}
	principal, tokens, err := s.cfg.MembershipJIT.ProvisionJoinAndIssue(ctx,
		FederatedAccount{Key: v.key, Email: p.Email, FullName: p.FullName, LegacyFullName: p.LegacyFullName, RequestID: requestID,
			LegacyProvider: v.legacyAuthProvider}, org, req)
	switch {
	case err == nil:
		return Login{PrincipalID: principal.ID, Email: principal.Email, OrgID: &org, Role: req.Role, Tokens: tokens}, nil
	case errors.Is(err, ErrSignupNotAvailable):
		return Login{}, deny(http.StatusForbidden, ReasonSignupUnavailable, "Sign-up through this provider is not available")
	case errors.Is(err, ErrIdentityConflict):
		return Login{}, conflict()
	case errors.Is(err, ErrInvalidEmail):
		return Login{}, deny(http.StatusBadRequest, ReasonMalformed, "Email address from OIDC claims is malformed")
	case errors.Is(err, ErrInvalidKey):
		return Login{}, authFailed(ReasonMalformed, err)
	case errors.Is(err, ErrSessionUnavailable):
		return Login{}, unavailable(err)
	case errors.Is(err, ErrNotOrgMember):
		return Login{}, notMember(row)
	case errors.Is(err, ErrPrincipalDisabled):
		return Login{}, deny(http.StatusForbidden, ReasonPrincipalDeactivated, "User account is disabled")
	default:
		return Login{}, internal(ReasonStoreUnavailable, err)
	}
}

func (s *Service) checkNewAccount(ctx context.Context, row Provider, v validated) *Error {
	p := v.profile
	if !p.EmailVerified {
		return deny(http.StatusForbidden, ReasonEmailUnverified, "No verified email address is available from this OIDC provider")
	}
	inUse, err := s.cfg.Identities.EmailInUse(ctx, p.Email)
	if errors.Is(err, ErrInvalidEmail) {
		return deny(http.StatusBadRequest, ReasonMalformed, "Email address from OIDC claims is malformed")
	}
	if err != nil {
		return internal(ReasonStoreUnavailable, err)
	}
	if inUse {
		return conflict()
	}
	if !row.AutoProvision {
		return s.provisioningOff(ctx, row)
	}
	return nil
}

// provisioningOff is the refusal of a new account a provider row does not allow.
func (s *Service) provisioningOff(ctx context.Context, row Provider) *Error {
	if strings.HasPrefix(row.Protocol, "oauth_") {
		return deny(http.StatusForbidden, ReasonProvisioningDisabled, "User not found and auto-provisioning is disabled")
	}
	return s.recordedProviderFailure(ctx, row, ProviderKind, stageProvisioning, msgAutoProvisionOff,
		deny(http.StatusBadRequest, ReasonProvisioningDisabled, detailProvisioningFails))
}

// checkProviderEmail is go-api's e-mail block of the OIDC callback (oidc.go), run on every sign-in before the
// lookup: a missing address is 400 (go-api's "OIDC claims missing email", answered as the authentication failure); with a domain list, an address with no "@" is 400 and a domain off the list 403.
// go-api's OAuth callback (oauth.go) has no malformed branch: there an address with no "@" is the domain 403, and
// the domain 403 carries its OAuth detail object (oauthDomainDeniedDetail).
func checkProviderEmail(row Provider, email string) *Error {
	if email == "" {
		if strings.HasPrefix(row.Protocol, "oauth_") {
			return deny(http.StatusBadRequest, ReasonMalformed, "Email address is missing from OIDC claims")
		}
		return authFailed(ReasonMalformed, errors.New("claims missing email"))
	}
	if len(row.AllowedDomains) == 0 {
		return nil
	}
	oauth := strings.HasPrefix(row.Protocol, "oauth_")
	if !strings.Contains(email, "@") && !oauth {
		return deny(http.StatusBadRequest, ReasonMalformed, "Email address from OIDC claims is malformed")
	}
	if emaildomain.Allowed(row.AllowedDomains, emailDomain(email)) {
		return nil
	}
	if oauth {
		return deny(http.StatusForbidden, ReasonDomainNotAllowed,
			map[string]string{"message": "Email domain is not allowed for this provider", "reason": "oauth_domain_not_allowed"})
	}
	return deny(http.StatusForbidden, ReasonDomainNotAllowed, "Email domain is not allowed for this provider")
}

// auditDenial writes go-api's OAuth denial row (recordSSOAuthenticatedDenial: protocol oauth, the stage, the
// sanitized message) before the refusal answers; a write error is the 500 go-api answers.
func (s *Service) auditDenial(ctx context.Context, row Provider, stage, message string) *Error {
	if s.cfg.DenialAudit == nil {
		return nil
	}
	if err := s.cfg.DenialAudit.Denied(ctx, DenialRow{OrgID: row.OrgID, ProviderID: row.ID, Protocol: "oauth", Stage: stage,
		ErrorMessage: pythonparity.SanitizeErrorTextHardened(message, 4000)}); err != nil {
		return internal(ReasonStoreUnavailable, err)
	}
	return nil
}

// conflictMessage is the one 409 answer for a sign-in that finds an account already holding the e-mail or the
// subject; it says nothing about which. The reason stays in the log and the audit row.
const conflictMessage = "This sign-in could not be completed. Contact your administrator if this continues."

func ambiguousIdentity() *Error {
	return deny(http.StatusConflict, ReasonIdentityConflict, conflictMessage)
}

func conflict() *Error {
	return deny(http.StatusConflict, ReasonEmailCollision, conflictMessage)
}

var errInsecureURL = errors.New("must use the https:// scheme (or an http:// loopback address)")

// validateHTTPSOrLoopback is go-api's shared redirect rule: https with a host,
// or http to a loopback host; no userinfo.
func validateHTTPSOrLoopback(candidate string) error {
	parsed, err := url.Parse(candidate)
	if err != nil || parsed.User != nil {
		return errInsecureURL
	}
	switch {
	case strings.EqualFold(parsed.Scheme, "https") && parsed.Host != "":
		return nil
	case strings.EqualFold(parsed.Scheme, "http"):
		switch parsed.Hostname() {
		case "localhost", "127.0.0.1", "::1":
			return nil
		}
	}
	return errInsecureURL
}
