package authapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity/local"
	"github.com/full-chaos/dev-health-ops/internal/auth/oauthgrant"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
)

// Credentials route patterns: go-api's own paths (internal/api/session/session.go).
const (
	PatternVerifyEmail        = "/api/v1/auth/verify"
	PatternResendVerification = "/api/v1/auth/resend-verification"
	PatternForgotPassword     = "/api/v1/auth/forgot-password"
	PatternResetPassword      = "/api/v1/auth/reset-password"
	PatternChangePassword     = "/api/v1/auth/change-password"
	opVerifyEmail             = "verify_email"
	opResendVerification      = "resend_verification"
	opForgotPassword          = "forgot_password"
	opResetPassword           = "reset_password"
	opChangePassword          = "change_password"
	textVerifyInvalid         = "Invalid or expired verification token"
	textVerified              = "Email verified successfully"
	textResendGeneric         = "If an account exists with that email, a verification link has been sent"
	textForgotGeneric         = "If the account exists, a password reset email has been sent"
	textResetInvalid          = "Invalid or expired token"
	textResetDone             = "Password reset successful"
	textCurrentRejected       = "Current password verification failed"
	textManagedAccount        = "Password is managed by your sign-in provider"
	textChangeNotAllowed      = "Password change is not allowed for this session"
	textChangeInvalid         = "Invalid password change request"
	textPasswordValidation    = "Password validation failed"
	reasonCredentialsRefusal  = "invalid_token"
	reasonPasswordPolicy      = "password_policy"
	reasonCurrentRejected     = "current_password_rejected"
	reasonManagedElsewhere    = "password_managed_elsewhere"
	reasonChangeNotAllowed    = "not_allowed"
)

// CredentialFlows is the link and password domain (*local.Flows).
type CredentialFlows interface {
	Verify(ctx context.Context, secret string) (local.FlowOutcome, error)
	Resend(ctx context.Context, email string) error
	Forgot(ctx context.Context, email string) error
	Reset(ctx context.Context, secret, newPassword string) (local.FlowOutcome, error)
	Change(ctx context.Context, req local.ChangeRequest) (local.FlowOutcome, error)
}

// CredentialDeps are the credentials routes' collaborators.
type CredentialDeps struct {
	Flows    CredentialFlows
	Sessions GuardedSessions
	Users    Users
	Issuer   *Issuer
	Logger   *slog.Logger
	Meter    metric.Meter
	// Limits holds the rate-limit windows and the digest key. Required.
	Limits *Limits
	// Actors is the one actor check (acrmint.PGImpersonation): change-password
	// refuses a principal on the actor side of an impersonation before it
	// writes. Required.
	Actors oauthgrant.Actors
}

type credentialHandlers struct {
	handlers
	compat compatHandlers
	change http.Handler
	flows  CredentialFlows
	actors oauthgrant.Actors

	limits              *Limits
	resetIP, resetToken *httpapi.KeyedLimiter
}

type (
	credentialInputKey struct{}
	changeAuthKey      struct{}
	changeBodyKey      struct{}
)

// credentialInput is one validated request: the secret or e-mail, the
// password, and the e-mail the rate-limit key reads.
type credentialInput struct {
	email, token, password, current string
}

type changeCaller struct {
	bearer Bearer
	record session.Record
}

// CredentialRoutes returns go-api's password and e-mail verification routes.
// Each registration is on a line of its own.
func CredentialRoutes(deps CredentialDeps) ([]httpapi.Route, error) {
	if deps.Flows == nil || deps.Sessions == nil || deps.Users == nil || deps.Issuer == nil || oauthgrant.NilActors(deps.Actors) {
		return nil, errors.New("authapi: credential routes need flows, sessions, users, an issuer and an actor check")
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	meter := deps.Meter
	if meter == nil {
		meter = otel.Meter("github.com/full-chaos/dev-health-ops/internal/auth/authapi")
	}
	rec, err := newRecorder(deps.Logger, meter)
	if err != nil {
		return nil, err
	}
	if deps.Limits == nil {
		return nil, errNoLimits
	}
	h := credentialHandlers{
		handlers: handlers{Deps: Deps{Sessions: deps.Sessions, Users: deps.Users, Issuer: deps.Issuer, Logger: deps.Logger}, rec: rec},
		compat:   compatHandlers{CompatDeps: CompatDeps{Logger: deps.Logger}, rec: rec},
		flows:    deps.Flows,
		actors:   deps.Actors,
		limits:   deps.Limits,
	}
	write := goAPIRefusal
	limited := func(validate httpapi.RequestValidator, limit httpapi.Limit, key httpapi.KeyFunc, next http.HandlerFunc) http.Handler {
		return httpapi.ValidateThenLimitDependency(validate, deps.Limits.limiter(limit), key, write)(next)
	}
	// mailLimited is limited with a per-client-address cap in front of the
	// per-account budget: validate, the address cap, the account budget.
	mailLimited := func(validate httpapi.RequestValidator, ipLimit, accountLimit httpapi.Limit, next http.HandlerFunc) http.Handler {
		account := httpapi.LimitWithDependency(deps.Limits.limiter(accountLimit), h.credentialAuthKey, write)(next)
		return httpapi.ValidateThenLimitDependency(validate, deps.Limits.limiter(ipLimit), clientKey, write)(account)
	}
	h.resetIP, h.resetToken = deps.Limits.limiter(resetIPLimit), deps.Limits.limiter(resetTokenLimit)
	h.change = limited(h.validateChange, changePasswordLimit, h.changePasswordKey, h.changePassword)
	flows := deps.Flows
	routes := []httpapi.Route{
		{Method: http.MethodGet, Pattern: PatternVerifyEmail, Handler: limited(h.validateVerify, verifyLimit, h.credentialAuthKey, h.verifyEmail(flows))},
		{Method: http.MethodPost, Pattern: PatternResendVerification, Handler: mailLimited(h.validateEmail(opResendVerification), resendIPLimit, resendLimit, h.mailLink(opResendVerification, textResendGeneric, flows.Resend))},
		{Method: http.MethodPost, Pattern: PatternForgotPassword, Handler: mailLimited(h.validateEmail(opForgotPassword), forgotIPLimit, forgotLimit, h.mailLink(opForgotPassword, textForgotGeneric, flows.Forgot))},
		{Method: http.MethodPost, Pattern: PatternResetPassword, Handler: h.resetPassword(flows)},
		{Method: http.MethodPost, Pattern: PatternChangePassword, Handler: h.authenticatedChange()},
	}
	register, err := h.registerRoute(flows)
	if err != nil {
		return nil, err
	}
	routes = append(routes, register)
	return mountBearerRoutes(deps.Issuer, deps.Logger, "change-password", routes, "POST "+PatternChangePassword), nil
}

func inputOf(r *http.Request) credentialInput {
	input, _ := r.Context().Value(credentialInputKey{}).(credentialInput)
	return input
}

// credentialAuthKey is get_auth_key with the e-mail digested: the client
// address and the request's normalized e-mail.
func (h credentialHandlers) credentialAuthKey(r *http.Request) string {
	return h.limits.accountKey(r, inputOf(r).email)
}

// changePasswordKey limits per signed-in principal, by digest.
func (h credentialHandlers) changePasswordKey(r *http.Request) string {
	if caller, ok := r.Context().Value(changeAuthKey{}).(changeCaller); ok {
		return "change-password:" + h.limits.digest("principal", caller.bearer.PrincipalID.String())
	}
	return "change-password:unknown"
}

func writeValidation(w http.ResponseWriter, errs pybody.Errors) {
	policy.WriteJSON(w, http.StatusUnprocessableEntity, pybody.Detail(errs), nil)
}

func (h credentialHandlers) withInput(r *http.Request, input credentialInput) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), credentialInputKey{}, input))
}

// validateVerify is verify_email's `token: Query(min_length=1)`.
func (h credentialHandlers) validateVerify(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	var errs pybody.Errors
	token, _ := errs.RequiredQueryString("token", pybody.LastQueryValue(httpapi.Query(r), "token"), 1)
	if len(errs) > 0 {
		h.compat.rec.record(r.Context(), opVerifyEmail, "denied", reasonMalformed, nil)
		writeValidation(w, errs)
		return nil, false
	}
	// The route reads the link secret only: an optional e-mail in the query is
	// the caller's to vary, so it is never part of the limit's key.
	return h.withInput(r, credentialInput{token: token}), true
}

// validateEmail is ResendVerificationRequest and ForgotPasswordRequest: one EmailStr.
func (h credentialHandlers) validateEmail(operation string) httpapi.RequestValidator {
	return func(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
		body, ok := h.compat.readCompatBody(w, r, operation, nil)
		if !ok {
			return nil, false
		}
		var errs pybody.Errors
		var email string
		if object, ok := errs.Object(body); ok {
			email, _ = errs.RequiredEmailStr(object, "email")
		}
		if len(errs) > 0 {
			h.compat.rec.record(r.Context(), operation, "denied", reasonMalformed, nil)
			writeValidation(w, errs)
			return nil, false
		}
		return h.withInput(r, credentialInput{email: email}), true
	}
}

func verifyModel(message string, verified bool) *pyjson.Object {
	out := pyjson.NewObject()
	out.Set("message", message)
	if verified {
		out.Set("verified", true)
	} else {
		out.Set("verified", nil)
	}
	return out
}

func (h credentialHandlers) verifyEmail(flows CredentialFlows) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		outcome, err := flows.Verify(r.Context(), inputOf(r).token)
		if err != nil {
			h.compat.fail(w, r, opVerifyEmail, err)
			return
		}
		if outcome.Kind != local.FlowOK {
			h.compat.refuseCompat(w, r, opVerifyEmail, http.StatusBadRequest, reasonCredentialsRefusal, textVerifyInvalid)
			return
		}
		h.compat.rec.record(r.Context(), opVerifyEmail, "success", reasonAccepted, nil)
		writeCompatModel(w, verifyModel(textVerified, true))
	}
}

// mailLink answers resend-verification and forgot-password: the same 200 for
// every address.
func (h credentialHandlers) mailLink(operation, message string, send func(context.Context, string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := send(r.Context(), inputOf(r).email); err != nil {
			h.compat.fail(w, r, operation, err)
			return
		}
		h.compat.rec.record(r.Context(), operation, "success", reasonAccepted, nil)
		writeCompatModel(w, verifyModel(message, false))
	}
}

// violationsDetail is {"detail": {"message": message, "errors": [...]}}.
func violationsDetail(message string, violations []string) *pyjson.Object {
	detail := policy.ErrorDetail(message)
	list := make([]pyjson.Value, len(violations))
	for i, v := range violations {
		list[i] = v
	}
	detail.Set("errors", list)
	return detail
}

// resetPassword is POST /api/v1/auth/reset-password: the model's 8 to 128
// characters, then the limits (go-api has none; these are stricter, per
// client address and per client address and link secret), then the flow.
func (h credentialHandlers) resetPassword(flows CredentialFlows) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := h.compat.readCompatBody(w, r, opResetPassword, nil)
		if !ok {
			return
		}
		var errs pybody.Errors
		var token, password string
		if object, ok := errs.Object(body); ok {
			token, _ = errs.RequiredString(object, "token", 0, 0)
			password, _ = errs.RequiredString(object, "new_password", 8, 128)
		}
		if len(errs) > 0 {
			h.compat.rec.record(r.Context(), opResetPassword, "denied", reasonMalformed, nil)
			writeValidation(w, errs)
			return
		}
		if !admit(w, r, goAPIRefusal, PatternResetPassword,
			charge{h.resetIP, clientKey(r)},
			charge{h.resetToken, h.limits.secretKey(r, token)}) {
			return
		}
		outcome, err := flows.Reset(r.Context(), token, password)
		if err != nil {
			h.compat.fail(w, r, opResetPassword, err)
			return
		}
		switch outcome.Kind {
		case local.FlowOK:
			h.compat.rec.record(r.Context(), opResetPassword, "success", reasonAccepted, nil)
			writeCompatModel(w, verifyModel(textResetDone, false))
		case local.FlowPolicy:
			h.compat.rec.record(r.Context(), opResetPassword, "denied", reasonPasswordPolicy, nil)
			policy.WriteDetail(w, http.StatusUnprocessableEntity, violationsDetail(textPasswordValidation, outcome.Violations), nil)
		default:
			h.compat.refuseCompat(w, r, opResetPassword, http.StatusBadRequest, reasonCredentialsRefusal, textResetInvalid)
		}
	})
}

// authenticatedChange reads the body, then resolves the bearer, as go-api's
// BodyFirst(Authenticated) does: a body that does not decode is answered
// before the bearer is looked at.
func (h credentialHandlers) authenticatedChange() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := h.compat.readCompatBody(w, r, opChangePassword, nil)
		if !ok {
			return
		}
		bearer, record, ok := h.authenticateWith(w, r, opChangePassword, h.goAPIBearerRefusal)
		if !ok {
			return
		}
		ctx := context.WithValue(r.Context(), changeAuthKey{}, changeCaller{bearer: bearer, record: record})
		ctx = context.WithValue(ctx, changeBodyKey{}, body)
		h.change.ServeHTTP(w, r.WithContext(ctx))
	})
}

// goAPIBearerRefusal answers a refused change-password bearer as go-api's guard does (policy.Guard currentUser):
// no Authorization header is "Not authenticated", a header that is not a bearer is "Invalid authorization header",
// any other refusal "Invalid or expired token", each a 401 with WWW-Authenticate: Bearer; a delegated bearer is go-api's
// 403 for an impersonated caller; an unavailable dependency is go-api's 503 and anything else its 500. go-api forwards this route unread while AUTH_PROXY_CREDENTIALS is on,
// so these are the bytes its clients got from go-api's guard before.
func (h credentialHandlers) goAPIBearerRefusal(w http.ResponseWriter, r *http.Request, operation string, answer refusal, err error) {
	result := "denied"
	if answer.status != http.StatusUnauthorized && answer.status != http.StatusForbidden {
		result = "error"
	}
	h.compat.rec.record(r.Context(), operation, result, answer.reason, err)
	writeGoAPIBearerRefusal(w, r, answer, textChangeNotAllowed)
}

// writeGoAPIBearerRefusal writes go-api's guard answer to a refused bearer:
// 401 with the guard's text, forbidden as the 403 text, 503 or 500.
func writeGoAPIBearerRefusal(w http.ResponseWriter, r *http.Request, answer refusal, forbidden string) {
	switch answer.status {
	case http.StatusForbidden:
		policy.WriteDetail(w, http.StatusForbidden, policy.ErrorDetail(forbidden), nil)
	case http.StatusUnauthorized:
		text := "Invalid or expired token"
		header := r.Header.Get("Authorization")
		if header == "" {
			text = "Not authenticated"
		} else if _, ok := policy.BearerToken(header); !ok {
			text = "Invalid authorization header"
		}
		policy.WriteAuthFailure(w, text, nil)
	case http.StatusServiceUnavailable:
		policy.WriteAuthFailure(w, "", policy.ErrUnavailable)
	default:
		policy.WriteInternal(w)
	}
}

// validateChange is the request model: a current password of 1 to 128
// characters and a new one of 8 to 128. The detail never echoes a field.
func (h credentialHandlers) validateChange(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	body, _ := r.Context().Value(changeBodyKey{}).(pybody.Body)
	var errs pybody.Errors
	var input credentialInput
	if object, ok := errs.Object(body); ok {
		input.current, _ = errs.RequiredString(object, "current_password", 1, 128)
		input.password, _ = errs.RequiredString(object, "new_password", 8, 128)
	}
	if len(errs) > 0 {
		h.compat.refuseCompat(w, r, opChangePassword, http.StatusUnprocessableEntity, reasonMalformed, textChangeInvalid)
		return nil, false
	}
	return h.withInput(r, input), true
}

func (h credentialHandlers) changePassword(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	caller, _ := ctx.Value(changeAuthKey{}).(changeCaller)
	input := inputOf(r)
	if err := h.Issuer.Preflight(ctx); err != nil {
		h.compat.unavailableCompat(w, r, opChangePassword, err)
		return
	}
	// The actor check, before every write: an actor is the delegated
	// session's 403, and a failed read fails closed as the 503.
	if impersonating, err := h.actors.ImpersonatingActor(ctx, caller.bearer.PrincipalID, caller.bearer.SessionID); err != nil {
		h.compat.unavailableCompat(w, r, opChangePassword, err)
		return
	} else if impersonating {
		h.compat.refuseCompat(w, r, opChangePassword, http.StatusForbidden, reasonChangeNotAllowed, textChangeNotAllowed)
		return
	}
	outcome, err := h.flows.Change(ctx, local.ChangeRequest{
		PrincipalID: caller.bearer.PrincipalID, OrganizationID: caller.record.OrganizationID,
		Current: input.current, New: input.password, Impersonated: caller.bearer.Impersonated,
		Actor: session.Actor{PrincipalID: &caller.bearer.PrincipalID, RequestID: requestid.Audit(ctx)},
	})
	if err != nil {
		h.compat.fail(w, r, opChangePassword, err)
		return
	}
	switch outcome.Kind {
	case local.FlowOK:
		h.changed(w, r, caller, outcome)
	case local.FlowPolicy:
		h.compat.rec.record(ctx, opChangePassword, "denied", reasonPasswordPolicy, nil)
		list := make([]pyjson.Value, len(outcome.Violations))
		for i, v := range outcome.Violations {
			list[i] = v
		}
		detail := pyjson.NewObject()
		detail.Set("violations", list)
		out := pyjson.NewObject()
		out.Set("detail", detail)
		policy.WriteJSON(w, http.StatusUnprocessableEntity, out, nil)
	case local.FlowCurrentRejected:
		h.compat.refuseCompat(w, r, opChangePassword, http.StatusForbidden, reasonCurrentRejected, textCurrentRejected)
	case local.FlowManagedAccount:
		h.compat.refuseCompat(w, r, opChangePassword, http.StatusForbidden, reasonManagedElsewhere, textManagedAccount)
	default:
		h.compat.refuseCompat(w, r, opChangePassword, http.StatusForbidden, reasonChangeNotAllowed, textChangeNotAllowed)
	}
}

// changed answers go-api's LoginResponse for the caller's new session, in the
// organization the issued row carries: the password write bound it only to a
// live membership.
func (h credentialHandlers) changed(w http.ResponseWriter, r *http.Request, caller changeCaller, outcome local.FlowOutcome) {
	ctx := r.Context()
	principal := caller.bearer.PrincipalID
	user, found, err := h.Users.State(ctx, principal)
	if err == nil && !found {
		err = errors.New("authapi: a password change's user is gone")
	}
	if err != nil {
		h.compat.fail(w, r, opChangePassword, err)
		return
	}
	var (
		membership *Membership
		org        *uuid.UUID
	)
	role := roleText(nil, false)
	if issuedOrg := outcome.Issued.Session.OrganizationID; issuedOrg != nil {
		value, member, err := h.Users.Role(ctx, principal, *issuedOrg)
		if err != nil {
			h.compat.fail(w, r, opChangePassword, err)
			return
		}
		if member {
			membership = &Membership{OrgID: *issuedOrg, Role: value}
			org, role = &membership.OrgID, roleText(value, true)
		}
	}
	issued := outcome.Issued
	tokens, err := h.Issuer.Tokens(ctx, Grant{PrincipalID: principal, OrganizationID: org, Role: role, SessionID: issued.Session.ID, User: user})
	if err != nil {
		h.compat.failMint(w, r, opChangePassword, err)
		return
	}
	h.compat.rec.record(ctx, opChangePassword, "success", reasonAccepted, nil)
	writeCompatModel(w, loginResponse(tokens, h.Issuer.ExpiresIn(), issued.Credential, membership == nil && !user.IsSuperuser,
		userInfo(principal, user, membership), nil))
}
