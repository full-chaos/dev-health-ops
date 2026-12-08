package session

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/audit"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/api/registerorg"
	"github.com/full-chaos/dev-health-ops/internal/auth/signedtoken"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// errInviteRefused carries services/invites.py accept_invite's ValueError
// text, which the routes answer as a 400.
type errInviteRefused struct{ message string }

func (e errInviteRefused) Error() string { return e.message }

// pendingInvite is the org_invites columns accept_invite reads.
type pendingInvite struct {
	ID          uuid.UUID
	OrgID       uuid.UUID
	Email       string
	Role        string
	InvitedByID *uuid.UUID
	ExpiresAt   time.Time
}

// validateInvite is services/invites.py validate_invite: the pending,
// unexpired invite token names, nil when Python returns None. An expired
// invite is marked expired there, but the route then refuses the request
// and the session rolls back, so the mark is never written.
func (h handlers) validateInvite(ctx context.Context, tx pgx.Tx, token string, now time.Time) (*pendingInvite, error) {
	valid, err := signedtoken.ValidAny(token, h.Mail.AcceptSecrets())
	if err != nil || !valid {
		return nil, err
	}
	var invite pendingInvite
	var status string
	err = tx.QueryRow(ctx, `SELECT id, org_id, email, role, invited_by_id, status, expires_at FROM org_invites WHERE token_hash = $1::text`,
		signedtoken.Hash(token)).Scan(&invite.ID, &invite.OrgID, &invite.Email, &invite.Role, &invite.InvitedByID, &status, &invite.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if status != "pending" || invite.ExpiresAt.Before(now) {
		return nil, nil
	}
	return &invite, nil
}

const (
	reasonInviteEmailMismatch   = "invite_email_mismatch"
	reasonInviteEmailUnverified = "invite_email_unverified"
)

// inviteEmailRefusal is the named reason an invite cannot be accepted by
// user, or "" when the user's verified email equals the invite's email after
// the same trim and lowercase the invite is created with.
func inviteEmailRefusal(invite *pendingInvite, user *userRow) string {
	if !user.IsVerified {
		return reasonInviteEmailUnverified
	}
	if pythonparity.Lower(pythonparity.Strip(user.Email)) != pythonparity.Lower(pythonparity.Strip(invite.Email)) {
		return reasonInviteEmailMismatch
	}
	return ""
}

// acceptInvite is services/invites.py accept_invite (its status and expiry
// re-check cannot fail after validateInvite in the same transaction): the
// new membership, or errInviteRefused when the user already belongs to
// the organization.
func (h handlers) acceptInvite(ctx context.Context, tx pgx.Tx, invite *pendingInvite, userID uuid.UUID, now time.Time) (uuid.UUID, error) {
	// The auth lock order (internal/auth/membership readPairs): the users rows
	// the INSERT's foreign keys check (the account, the inviter) FOR KEY SHARE,
	// one row per statement in id order (the text order of the lowercase uuid
	// is Postgres's uuid order), before the INSERT checks them in its own
	// trigger order.
	referenced := []uuid.UUID{userID}
	if invite.InvitedByID != nil && *invite.InvitedByID != userID {
		referenced = append(referenced, *invite.InvitedByID)
		if referenced[1].String() < referenced[0].String() {
			referenced[0], referenced[1] = referenced[1], referenced[0]
		}
	}
	for _, id := range referenced {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM users WHERE id = $1::uuid FOR KEY SHARE`, id); err != nil {
			return uuid.UUID{}, err
		}
	}
	// Then the invite row FOR UPDATE (step 4), before the membership check and
	// INSERT (step 5; its foreign key check holds the organization row): the
	// organization delete takes the invite rows before the membership rows.
	// validateInvite read the row with no lock: an organization delete or a
	// revoke that committed since is seen here, and refused as validateInvite
	// refuses it.
	var status string
	var expiresAt time.Time
	err := tx.QueryRow(ctx, `SELECT status, expires_at FROM org_invites WHERE id = $1::uuid FOR UPDATE`, invite.ID).Scan(&status, &expiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.UUID{}, errInviteRefused{"Invalid or expired invite"}
	}
	if err != nil {
		return uuid.UUID{}, err
	}
	// The expiry is judged now, with the row held: the request may have
	// waited for the row past the time it started at.
	if status != "pending" || expiresAt.Before(h.Now()) {
		return uuid.UUID{}, errInviteRefused{"Invalid or expired invite"}
	}
	var member bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM memberships WHERE org_id = $1::uuid AND user_id = $2::uuid)`,
		invite.OrgID, userID).Scan(&member); err != nil {
		return uuid.UUID{}, err
	}
	if member {
		return uuid.UUID{}, errInviteRefused{"User is already a member of this organization"}
	}
	id := h.NewUUID()
	if err := insertMembership(ctx, tx, id, userID, invite.OrgID, invite.Role, invite.InvitedByID, now); err != nil {
		return uuid.UUID{}, err
	}
	_, err = tx.Exec(ctx, `UPDATE org_invites SET status = 'accepted', accepted_at = $2, updated_at = $2 WHERE id = $1::uuid`,
		invite.ID, now.UTC())
	return id, err
}

// organizationName reads organizations.name; found is false without a row.
func organizationName(ctx context.Context, tx pgx.Tx, id uuid.UUID) (name string, found bool, err error) {
	err = tx.QueryRow(ctx, `SELECT name FROM organizations WHERE id = $1::uuid`, id).Scan(&name)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return name, err == nil, err
}

// callerRow is the invites routes' head: the caller's users row, or the
// refusal they answer (401 "Invalid user identity" / "User not found").
func (h handlers) callerRow(w http.ResponseWriter, r *http.Request, tx pgx.Tx) (*userRow, bool) {
	caller := policy.UserFrom(r.Context())
	id := parseUUID(&caller.UserID)
	if id == nil {
		refuse(w, http.StatusUnauthorized, "Invalid user identity")
		return nil, false
	}
	user, err := h.userByID(r.Context(), tx, *id)
	if err != nil {
		h.fail(w, r, "load user", err)
		return nil, false
	}
	if user == nil {
		refuse(w, http.StatusUnauthorized, "User not found")
		return nil, false
	}
	return user, true
}

// joinByInvite validates token, accepts it for user and audits the join. It
// writes the refusal itself and returns false on any failure.
func (h handlers) joinByInvite(w http.ResponseWriter, r *http.Request, tx pgx.Tx, user *userRow, token, description string, now time.Time) (*membershipRow, string, bool) {
	if h.Mail.RefuseUnconfigured(w) {
		return nil, "", false
	}
	ctx := r.Context()
	invite, err := h.validateInvite(ctx, tx, token, now)
	if err != nil {
		h.fail(w, r, "validate invite", err)
		return nil, "", false
	}
	if invite == nil {
		refuse(w, http.StatusBadRequest, "Invalid or expired invite")
		return nil, "", false
	}
	if reason := inviteEmailRefusal(invite, user); reason != "" {
		refuse(w, http.StatusForbidden, reason)
		return nil, "", false
	}
	orgName, found, err := organizationName(ctx, tx, invite.OrgID)
	if err != nil {
		h.fail(w, r, "load organization", err)
		return nil, "", false
	}
	if !found {
		refuse(w, http.StatusNotFound, "Organization not found")
		return nil, "", false
	}
	membershipID, err := h.acceptInvite(ctx, tx, invite, user.ID, now)
	var refused errInviteRefused
	if errors.As(err, &refused) {
		refuse(w, http.StatusBadRequest, refused.message)
		return nil, "", false
	}
	if err != nil {
		h.fail(w, r, "accept invite", err)
		return nil, "", false
	}
	changes := pyjson.NewObject()
	changes.Set("invite_id", invite.ID.String())
	changes.Set("user_id", user.ID.String())
	changes.Set("role", invite.Role)
	userID := user.ID
	if err := h.emitAudit(ctx, tx, r, auditEntry{orgID: invite.OrgID, action: audit.ActionMemberJoined, resourceType: audit.ResourceMembership,
		resourceID: membershipID.String(), userID: &userID, description: description, changes: changes}); err != nil {
		h.fail(w, r, "audit", err)
		return nil, "", false
	}
	role := invite.Role
	joined := now
	return &membershipRow{OrgID: invite.OrgID, Role: &role, JoinedAt: &joined, CreatedAt: now}, orgName, true
}

// commitThenIssue commits tx and then, as _issue_membership_tokens runs
// after the route's commit, mints and stores the token pair in a second
// transaction, and writes the membership token response. The new pair
// supersedes the caller's own session, as switch-org does: auth-service
// revokes it in the transaction that creates the new one. A caller whose
// session ended first gets 401; the organization and membership stay committed.
func (h handlers) commitThenIssue(w http.ResponseWriter, r *http.Request, tx pgx.Tx, user *userRow, membership *membershipRow, orgName string) {
	ctx := r.Context()
	if err := tx.Commit(ctx); err != nil {
		h.fail(w, r, "commit", err)
		return
	}
	issue, err := h.Pool.Begin(ctx)
	if err != nil {
		h.fail(w, r, "begin", err)
		return
	}
	defer func() { _ = issue.Rollback(context.Background()) }()
	var predecessor *uuid.UUID
	if caller := policy.UserFrom(ctx); caller != nil {
		predecessor = caller.SessionID
	}
	pair, err := h.issueMembershipTokensSuperseding(ctx, issue, r, user, membership, predecessor)
	if callerSessionEnded(err) {
		h.Logger.WarnContext(ctx, "api session route refused", "step", "issue tokens", "reason", "caller session ended")
		policy.WriteAuthFailure(w, "Invalid or expired token", nil)
		return
	}
	if refreshOrgGone(err) || (issuerRefusedTheOrg(err) && orgGone(ctx, issue, membership.OrgID)) {
		// An organization delete committed after the membership did: the
		// delete removed the membership, and the token cannot name the
		// organization (the local token write's FK; with auth-service
		// issuing, its not_entitled refusal and no organization row).
		h.Logger.WarnContext(ctx, "api session route refused", "step", "issue tokens", "reason", "organization deleted")
		refuse(w, http.StatusNotFound, "Organization not found")
		return
	}
	if err != nil {
		h.fail(w, r, "issue tokens", err)
		return
	}
	if err := issue.Commit(ctx); err != nil {
		h.fail(w, r, "commit tokens", err)
		return
	}
	out := pyjson.NewObject()
	out.Set("access_token", pair.access)
	out.Set("refresh_token", pair.refresh)
	out.Set("token_type", "bearer")
	out.Set("expires_in", expiresInOf(pair))
	out.Set("org_id", membership.OrgID.String())
	out.Set("org_name", orgName)
	out.Set("role", roleText(membership.Role))
	setSessionAccessToken(out, pair)
	policy.WriteModel(w, http.StatusOK, out, nil)
}

// acceptInviteRoute is POST /api/v1/auth/accept-invite (invites.py).
func (h handlers) acceptInviteRoute(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	body, _ := policy.BodyFrom(ctx)
	var errs pybody.Errors
	var token string
	if object, ok := errs.Object(body); ok {
		token, _ = errs.RequiredString(object, "token", 0, 0)
	}
	if len(errs) > 0 {
		writeValidation(w, errs)
		return
	}
	if h.Provision != nil {
		h.joinInAuth(w, r, token, "Invite accepted", false)
		return
	}
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		h.fail(w, r, "begin", err)
		return
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	user, ok := h.callerRow(w, r, tx)
	if !ok {
		return
	}
	membership, orgName, ok := h.joinByInvite(w, r, tx, user, token, "Invite accepted", h.Now())
	if !ok {
		return
	}
	h.commitThenIssue(w, r, tx, user, membership, orgName)
}

// validateOrganizationName is services/users.py validate_organization_name.
func validateOrganizationName(name *string) (string, error) {
	normalized := ""
	if name != nil {
		normalized = pythonparity.Strip(*name)
	}
	if normalized == "" {
		return "", errors.New("Workspace name is required")
	}
	if len(pyjson.Runes(normalized)) > 100 {
		return "", errors.New("Workspace name must be 100 characters or fewer")
	}
	return normalized, nil
}

// onboard is POST /api/v1/auth/onboard (invites.py).
func (h handlers) onboard(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	body, _ := policy.BodyFrom(ctx)
	var errs pybody.Errors
	var action string
	var orgName, inviteCode *string
	if object, ok := errs.Object(body); ok {
		action, _ = errs.RequiredString(object, "action", 0, 0)
		if value, present := errs.OptionalString(object, "org_name", 0, 0); present {
			orgName = &value
		}
		if value, present := errs.OptionalString(object, "invite_code", 0, 0); present {
			inviteCode = &value
		}
	}
	if len(errs) > 0 {
		writeValidation(w, errs)
		return
	}
	if h.Provision != nil && action == "join_org" {
		code := ""
		if inviteCode != nil {
			code = *inviteCode
		}
		h.joinInAuth(w, r, code, "Invite accepted during onboarding", true)
		return
	}
	if h.Provision != nil && action == "create_org" {
		h.onboardInAuth(w, r, orgName)
		return
	}
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		h.fail(w, r, "begin", err)
		return
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	user, ok := h.callerRow(w, r, tx)
	if !ok {
		return
	}
	var onboarded bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM memberships WHERE user_id = $1::uuid)`, user.ID).Scan(&onboarded); err != nil {
		h.fail(w, r, "load memberships", err)
		return
	}
	if onboarded {
		refuse(w, http.StatusBadRequest, "Already onboarded")
		return
	}
	now := h.Now()
	if action == "join_org" {
		if inviteCode == nil || *inviteCode == "" {
			refuse(w, http.StatusBadRequest, "invite_code is required")
			return
		}
		membership, name, ok := h.joinByInvite(w, r, tx, user, *inviteCode, "Invite accepted during onboarding", now)
		if !ok {
			return
		}
		h.commitThenIssue(w, r, tx, user, membership, name)
		return
	}
	if action != "create_org" {
		refuse(w, http.StatusBadRequest, "Invalid action. Use 'create_org' or 'join_org'")
		return
	}
	name, err := validateOrganizationName(orgName)
	if err != nil {
		refuseViolations(w, http.StatusUnprocessableEntity, err.Error(), []string{err.Error()})
		return
	}
	orgID := h.NewUUID()
	if err := insertOrganization(ctx, tx, orgID, registerorg.OnboardSlug(name, user.ID), name, now); err != nil {
		h.fail(w, r, "insert organization", err)
		return
	}
	if err := insertMembership(ctx, tx, h.NewUUID(), user.ID, orgID, "owner", nil, now); err != nil {
		h.fail(w, r, "insert membership", err)
		return
	}
	changes := pyjson.NewObject()
	changes.Set("organization_name", name)
	userID := user.ID
	if err := h.emitAudit(ctx, tx, r, auditEntry{orgID: orgID, action: audit.ActionCreate, resourceType: audit.ResourceOrganization,
		resourceID: orgID.String(), userID: &userID, description: "Organization created during onboarding", changes: changes}); err != nil {
		h.fail(w, r, "audit", err)
		return
	}
	role := "owner"
	h.commitThenIssue(w, r, tx, user, &membershipRow{OrgID: orgID, Role: &role, JoinedAt: &now, CreatedAt: now}, name)
}
