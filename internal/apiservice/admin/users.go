package admin

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/passwordpolicy"
)

const usersPrefix = "/api/v1/admin"

// adminUserKey is the Go equivalent of rate_limit.py's get_admin_user_key:
// the CALLING admin's own identity, not the target of the request. It runs
// only where a Guard has already authenticated the caller (policy.UserFrom
// is populated), which every route this key_func is applied to already
// requires -- unlike Python's version, it never falls back to an IP key,
// because httpapi.LimitWith is wired inside the authenticated part of
// the chain and so never sees an unauthenticated request at all.
func adminUserKey(r *http.Request) string {
	user := policy.UserFrom(r.Context())
	if user == nil {
		return ""
	}
	return "admin-user:" + user.ID.String()
}

// setPasswordInput is UserSetPassword after validation.
type setPasswordInput struct{ AdminPassword, Password string }

type setPasswordInputKey struct{}

// validateSetPasswordBody is UserSetPassword's pydantic validation (both
// fields 8 to 128 characters), run BEFORE the keyed rate limiter as FastAPI
// does: a malformed body is a 422 that costs no allowance (CHAOS-6435).
func validateSetPasswordBody(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	input, errs := parseSetPasswordBody(bodyFromContext(r.Context()))
	if len(errs) > 0 {
		policy.WriteJSON(w, http.StatusUnprocessableEntity, pybody.Detail(errs), nil)
		return nil, false
	}
	return r.WithContext(context.WithValue(r.Context(), setPasswordInputKey{}, input)), true
}

func parseSetPasswordBody(body pybody.Body) (setPasswordInput, pybody.Errors) {
	var errs pybody.Errors
	object, ok := errs.Object(body)
	var input setPasswordInput
	if ok {
		input.AdminPassword, _ = errs.RequiredString(object, "admin_password", 8, 128)
		input.Password, _ = errs.RequiredString(object, "password", 8, 128)
	}
	return input, errs
}

func (h *handlers) userRoutes() []httpapi.Route {
	return []httpapi.Route{
		{Method: http.MethodGet, Pattern: usersPrefix + "/users", Handler: h.guard.WrapAdminOr(policy.ActionAdminUsers, http.HandlerFunc(h.listUsers))},
		{Method: http.MethodGet, Pattern: usersPrefix + "/users/{user_id}", Handler: h.guard.WrapAdminOr(policy.ActionAdminUsers, http.HandlerFunc(h.getUser))},
		{Method: http.MethodPost, Pattern: usersPrefix + "/users", Handler: h.bodyFirstAdminOr(policy.ActionAdminUsers, http.HandlerFunc(h.createUser))},
		{Method: http.MethodPatch, Pattern: usersPrefix + "/users/{user_id}", Handler: h.bodyFirstAdminOr(policy.ActionAdminUsers, http.HandlerFunc(h.updateUser))},
		{Method: http.MethodPost, Pattern: usersPrefix + "/users/{user_id}/password",
			Handler: h.bodyFirstAdminOr(policy.ActionAdminUsers,
				httpapi.ValidateThenLimitDependency(validateSetPasswordBody, h.passwordLimiter, adminUserKey, h.write)(http.HandlerFunc(h.setUserPassword)))},
		{Method: http.MethodDelete, Pattern: usersPrefix + "/users/{user_id}", Handler: h.guard.WrapAdminOr(policy.ActionAdminUsers, http.HandlerFunc(h.deleteUser))},
	}
}

func userResponseObject(u *fullUser) *pyjson.Object {
	out := pyjson.NewObject()
	out.Set("id", u.ID.String())
	out.Set("email", u.Email)
	out.Set("username", optionalString(u.Username))
	out.Set("full_name", optionalString(u.FullName))
	out.Set("avatar_url", optionalString(u.AvatarURL))
	out.Set("auth_provider", optionalString(u.AuthProvider))
	out.Set("is_active", u.IsActive)
	out.Set("is_verified", u.IsVerified)
	out.Set("is_superuser", u.IsSuperuser)
	out.Set("last_login_at", optionalTime(u.LastLoginAt))
	out.Set("created_at", pyTimeString(u.CreatedAt))
	out.Set("updated_at", pyTimeString(u.UpdatedAt))
	return out
}

func optionalString(s *string) pyjson.Value {
	if s == nil {
		return nil
	}
	return *s
}

func optionalTime(t *time.Time) pyjson.Value {
	if t == nil {
		return nil
	}
	return pyTimeString(*t)
}

// requestedOrgHeader is the X-Org-Id the users routes scope by. While the
// caller has a live impersonation session the target's org is the only org
// the request may name: a raw header (or its absence, which would mean the
// global list for a superuser) never widens an impersonation (CHAOS-9510).
func requestedOrgHeader(r *http.Request) string {
	if session := policy.ImpersonationFrom(r.Context()); session != nil {
		return session.TargetOrgID.String()
	}
	return r.Header.Get("X-Org-Id")
}

// listUsers is users.py's list_users: X-Org-Id header present -> org-scoped;
// absent + superuser -> global; absent + non-superuser -> the JWT org_id.
func (h *handlers) listUsers(w http.ResponseWriter, r *http.Request) {
	user := policy.UserFrom(r.Context())
	ctx := r.Context()
	query := httpapi.Query(r)

	limit, qerr := queryInt(query, "limit", 100)
	if qerr != nil {
		writeQueryError(w, qerr)
		return
	}
	offset, qerr := queryInt(query, "offset", 0)
	if qerr != nil {
		writeQueryError(w, qerr)
		return
	}
	activeOnly, qerr := queryBool(query, "active_only", true)
	if qerr != nil {
		writeQueryError(w, qerr)
		return
	}
	search, qerr := querySearch(query, "q")
	if qerr != nil {
		writeQueryError(w, qerr)
		return
	}
	filter := listUsersFilter{Limit: limit, Offset: offset, ActiveOnly: activeOnly, Search: search}

	xOrgID := requestedOrgHeader(r)
	var (
		users []*fullUser
		err   error
	)
	holdsAdminUsers := false
	if xOrgID == "" {
		held, decisionErr := policy.HoldsPlatform(ctx, user, policy.ActionAdminUsers)
		if decisionErr != nil {
			policy.WritePlatformDecisionRefusal(w, decisionErr)
			return
		}
		holdsAdminUsers = held
	}
	switch {
	case xOrgID != "":
		orgID, parseErr := uuid.Parse(xOrgID)
		if parseErr != nil {
			policy.WriteDetail(w, http.StatusBadRequest, "Invalid organization id", nil)
			return
		}
		if !h.ensureOrgAdminAccess(ctx, w, user, orgID) {
			h.logger.DebugContext(ctx, "admin: list users refused: caller is not an admin of the requested org", "caller", user.ID, "org", orgID)
			return
		}
		users, err = h.store.listUsersByOrg(ctx, orgID, filter)
	case holdsAdminUsers:
		users, err = h.store.listAllUsers(ctx, filter)
	default:
		orgIDRaw, ok := orgIDForNonSuperuser(ctx, w, user)
		if !ok {
			return
		}
		orgID, parseErr := uuid.Parse(orgIDRaw)
		if parseErr != nil {
			policy.WriteInternal(w)
			return
		}
		users, err = h.store.listUsersByOrg(ctx, orgID, filter)
	}
	if err != nil {
		h.logger.ErrorContext(ctx, "admin: list users failed", "error", err)
		policy.WriteInternal(w)
		return
	}
	list := make([]pyjson.Value, len(users))
	for i, u := range users {
		list[i] = userResponseObject(u)
	}
	policy.WriteModel(w, http.StatusOK, list, nil)
}

// getUser is users.py's get_user.
func (h *handlers) getUser(w http.ResponseWriter, r *http.Request) {
	user := policy.UserFrom(r.Context())
	ctx := r.Context()
	orgIDRaw, ok := orgIDForNonSuperuser(ctx, w, user)
	if !ok {
		return
	}
	targetID, ok := pathUserID(w, r)
	if !ok {
		return
	}
	target, err := h.store.fullUserByID(ctx, targetID)
	if err != nil {
		h.logger.ErrorContext(ctx, "admin: get user failed", "error", err)
		policy.WriteInternal(w)
		return
	}
	if target == nil {
		policy.WriteDetail(w, http.StatusNotFound, "User not found", nil)
		return
	}
	orgID, orgErr := parseOptionalOrgID(orgIDRaw)
	if orgErr != nil {
		policy.WriteInternal(w)
		return
	}
	if !h.ensureUserInScope(ctx, w, user, orgID, targetID) {
		return
	}
	policy.WriteModel(w, http.StatusOK, userResponseObject(target), nil)
}

// createUserRoles are the roles an add may give: "owner" moves only through
// transfer-ownership.
var createUserRoles = map[string]bool{"admin": true, "member": true, "viewer": true}

// createUser is users.py's create_user plus the org membership the Python
// route never wrote (CHAOS-8969): an org-scoped create (X-Org-Id, else a
// non-superuser's own org claim) writes the user and its membership in one
// transaction, because the org Users list reads users JOIN memberships. A
// superuser with no org scope creates a platform user with no membership.
func (h *handlers) createUser(w http.ResponseWriter, r *http.Request) {
	caller := policy.UserFrom(r.Context())
	ctx := r.Context()
	body := bodyFromContext(ctx)
	var errs pybody.Errors
	object, ok := errs.Object(body)
	var email, password, username, fullName, authProvider, authProviderID string
	var isVerified, isSuperuser bool
	var fullNamePresent, authProviderPresent, authProviderIDPresent bool
	role, rolePresent := "member", false
	if ok {
		if value, present := errs.RequiredString(object, "email", 1, 0); present && !errs.RefuseTextForm(pyjson.ClassEmail, "email", value) {
			email = value
		}
		password, _ = errs.OptionalString(object, "password", 8, 128)
		username, _ = errs.OptionalString(object, "username", 0, 0)
		fullName, fullNamePresent = errs.OptionalDisplayText(object, "full_name")
		// auth_provider/is_verified/is_superuser are pydantic fields with a
		// DEFAULT, not `| None` -- DefaultedString/DefaultedBool: present is
		// false only when the key is absent (apply the same default Python
		// does), but an explicit null is a type error there, never a silent
		// fall-back to the default (see their doc comments).
		authProvider, authProviderPresent = errs.DefaultedString(object, "auth_provider", 0, 0)
		authProviderID, authProviderIDPresent = errs.OptionalString(object, "auth_provider_id", 0, 0)
		isVerified, _ = errs.DefaultedBool(object, "is_verified")
		isSuperuser, _ = errs.DefaultedBool(object, "is_superuser")
		var roleValue string
		if roleValue, rolePresent = errs.OptionalString(object, "role", 0, 0); rolePresent {
			role = roleValue
		}
	}
	if len(errs) > 0 {
		policy.WriteJSON(w, http.StatusUnprocessableEntity, pybody.Detail(errs), nil)
		return
	}
	if password != "" && refusePasswordPolicy(w, password) {
		return
	}

	provider, providerID := "local", (*string)(nil)
	if authProviderPresent {
		provider = authProvider
	}
	if authProviderIDPresent {
		providerID = &authProviderID
	}
	if identity.RefuseInvalidProviderID(provider, providerID) != nil {
		writeInvalidProviderID(w)
		return
	}

	orgID, scoped := h.createUserOrg(ctx, w, r, caller)
	if !scoped {
		return
	}
	if orgID == uuid.Nil && rolePresent {
		policy.WriteDetail(w, http.StatusBadRequest, "A role needs an organization: send X-Org-Id", nil)
		return
	}
	if orgID != uuid.Nil && !createUserRoles[role] {
		policy.WriteDetail(w, http.StatusBadRequest, "Invalid role: "+role+" (use admin, member or viewer)", nil)
		return
	}

	in := userCreateInput{Email: &email, IsVerified: isVerified, IsSuperuser: isSuperuser}
	if username != "" {
		in.Username = &username
	}
	// full_name/auth_provider_id are gated on PRESENCE, not on the
	// validated value being non-empty: Python's User() constructor stores
	// an explicitly-empty string verbatim (full_name=full_name,
	// auth_provider_id=auth_provider_id -- no truthy check, unlike
	// username, which the service layer DOES truthy-check; see
	// insertUser's own comment). Gating on the string's own emptiness here
	// silently turned an explicit "" into a stored NULL, diverging from
	// Python's verbatim empty string.
	if fullNamePresent {
		in.FullName = &fullName
	}
	if authProviderPresent {
		in.AuthProvider = &authProvider
	}
	if authProviderIDPresent {
		in.AuthProviderID = &authProviderID
	}
	h.createUserInAuth(ctx, w, r, caller, in, password, orgID, role)
}

// createUserOrg is the organization an add joins the new user to: X-Org-Id
// when sent, else a non-superuser's org claim; uuid.Nil is a superuser's
// platform create. ok is false when a response was already written.
func (h *handlers) createUserOrg(ctx context.Context, w http.ResponseWriter, r *http.Request, caller *policy.User) (uuid.UUID, bool) {
	raw := requestedOrgHeader(r)
	if raw == "" {
		held, err := policy.HoldsPlatform(ctx, caller, policy.ActionAdminUsers)
		if err != nil {
			policy.WritePlatformDecisionRefusal(w, err)
			return uuid.Nil, false
		}
		if held {
			return uuid.Nil, true
		}
		claim, ok := orgIDForNonSuperuser(ctx, w, caller)
		if !ok {
			return uuid.Nil, false
		}
		raw = claim
	}
	orgID, err := uuid.Parse(raw)
	if err != nil {
		policy.WriteDetail(w, http.StatusBadRequest, "Invalid organization id", nil)
		return uuid.Nil, false
	}
	if !h.ensureOrgAdminAccess(ctx, w, caller, orgID) {
		return uuid.Nil, false
	}
	return orgID, true
}

// updateUser is users.py's update_user.
func (h *handlers) updateUser(w http.ResponseWriter, r *http.Request) {
	user := policy.UserFrom(r.Context())
	ctx := r.Context()
	orgIDRaw, ok := orgIDForNonSuperuser(ctx, w, user)
	if !ok {
		return
	}
	targetID, ok := pathUserID(w, r)
	if !ok {
		return
	}
	var errs pybody.Errors
	patch := parseUserUpdate(&errs, bodyFromContext(ctx))
	if len(errs) > 0 {
		policy.WriteJSON(w, http.StatusUnprocessableEntity, pybody.Detail(errs), nil)
		return
	}
	existing, err := h.store.fullUserByID(ctx, targetID)
	if err != nil {
		h.logger.ErrorContext(ctx, "admin: update user lookup failed", "error", err)
		policy.WriteInternal(w)
		return
	}
	if existing == nil {
		policy.WriteDetail(w, http.StatusNotFound, "User not found", nil)
		return
	}
	orgID, orgErr := parseOptionalOrgID(orgIDRaw)
	if orgErr != nil {
		policy.WriteInternal(w)
		return
	}
	if !h.ensureUserInScope(ctx, w, user, orgID, targetID) {
		return
	}
	h.updateUserInAuth(ctx, w, user, orgID, existing, patch)
}

// setUserPassword is users.py's set_user_password: rate-limited
// (ADMIN_PASSWORD_LIMIT), requires the ACTING admin's own password, and
// audits the change.
func (h *handlers) setUserPassword(w http.ResponseWriter, r *http.Request) {
	user := policy.UserFrom(r.Context())
	ctx := r.Context()
	orgIDRaw, ok := orgIDForNonSuperuser(ctx, w, user)
	if !ok {
		return
	}
	targetID, ok := pathUserID(w, r)
	if !ok {
		return
	}

	// UserSetPassword's field constraints were validated by
	// validateSetPasswordBody before the rate limiter ran.
	input, _ := ctx.Value(setPasswordInputKey{}).(setPasswordInput)
	adminPassword, newPassword := input.AdminPassword, input.Password

	if violations := passwordpolicy.ValidateForHash(newPassword); len(violations) > 0 {
		detail := pyjson.NewObject()
		list := make([]pyjson.Value, len(violations))
		for i, v := range violations {
			list[i] = v
		}
		detail.Set("violations", list)
		out := pyjson.NewObject()
		out.Set("detail", detail)
		policy.WriteJSON(w, http.StatusUnprocessableEntity, out, nil)
		return
	}

	target, err := h.store.fullUserByID(ctx, targetID)
	if err != nil {
		h.logger.ErrorContext(ctx, "admin: set password lookup failed", "error", err)
		policy.WriteInternal(w)
		return
	}
	if target == nil {
		policy.WriteDetail(w, http.StatusNotFound, "User not found", nil)
		return
	}
	orgID, orgErr := parseOptionalOrgID(orgIDRaw)
	if orgErr != nil {
		policy.WriteInternal(w)
		return
	}
	if !h.ensureUserInScope(ctx, w, user, orgID, targetID) {
		return
	}
	h.setUserPasswordInAuth(ctx, w, r, user, target, orgID, adminPassword, newPassword)
}

// deleteUser is users.py's delete_user, with the two modes of CHAOS-10019 (D6051): by default the user is soft-deleted (the row
// stays, is_active false; a repeat answers 404 like a deleted user); ?force=true deletes the row for good and keeps the audit, billing-audit and refund rows with a null
// user. The answer is {"deleted": true} in both modes.
func (h *handlers) deleteUser(w http.ResponseWriter, r *http.Request) {
	user := policy.UserFrom(r.Context())
	ctx := r.Context()
	orgIDRaw, ok := orgIDForNonSuperuser(ctx, w, user)
	if !ok {
		return
	}
	targetID, ok := pathUserID(w, r)
	if !ok {
		return
	}
	mode := DeleteSoft
	// every force value must be a boolean: a repeated parameter with one malformed value is refused, never read as its first value
	for _, raw := range httpapi.Query(r)["force"] {
		force, err := strconv.ParseBool(raw)
		if err != nil {
			policy.WriteDetail(w, http.StatusUnprocessableEntity, "force must be true or false", nil)
			return
		}
		if force {
			mode = DeleteForce
		}
	}
	existing, err := h.store.fullUserByID(ctx, targetID)
	if err != nil {
		h.logger.ErrorContext(ctx, "admin: delete user lookup failed", "error", err)
		policy.WriteInternal(w)
		return
	}
	if existing == nil {
		policy.WriteDetail(w, http.StatusNotFound, "User not found", nil)
		return
	}
	orgID, orgErr := parseOptionalOrgID(orgIDRaw)
	if orgErr != nil {
		policy.WriteInternal(w)
		return
	}
	if !h.ensureUserInScope(ctx, w, user, orgID, targetID) {
		return
	}
	h.deleteUserInAuth(ctx, w, user, orgID, existing, mode)
}

// parseUserUpdate reads the optional fields of a user update body.
func parseUserUpdate(errs *pybody.Errors, body pybody.Body) userUpdate {
	object, ok := errs.Object(body)
	patch := userUpdate{}
	if ok {
		if v, present := errs.OptionalString(object, "email", 0, 0); present && !errs.RefuseTextForm(pyjson.ClassEmail, "email", v) {
			patch.Email = &v
		}
		if v, present := errs.OptionalString(object, "username", 0, 0); present {
			patch.Username = &v
		}
		if v, present := errs.OptionalDisplayText(object, "full_name"); present {
			patch.FullName = &v
		}
		if v, present := errs.OptionalURLString(object, "avatar_url"); present {
			patch.AvatarURL = &v
		}
		if v, present := errs.OptionalBool(object, "is_active"); present {
			patch.IsActive = &v
		}
		if v, present := errs.OptionalBool(object, "is_verified"); present {
			patch.IsVerified = &v
		}
		if v, present := errs.OptionalBool(object, "is_superuser"); present {
			patch.IsSuperuser = &v
		}
	}
	return patch
}
