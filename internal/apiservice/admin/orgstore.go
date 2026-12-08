package admin

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// organization is users.py's Organization row (organizations.py's
// _organization_response's source).
type organization struct {
	ID          uuid.UUID
	Slug        string
	Name        string
	Description *string
	Settings    []byte // raw json column bytes, "{}" when empty
	Tier        string
	ManagedBy   string
	IsActive    bool
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

const orgColumns = `id, slug, name, description, settings, tier, managed_by, is_active, created_at, updated_at`

func scanOrganization(row pgx.Row) (*organization, error) {
	var org organization
	err := row.Scan(&org.ID, &org.Slug, &org.Name, &org.Description, &org.Settings,
		&org.Tier, &org.ManagedBy, &org.IsActive, &org.CreatedAt, &org.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &org, nil
}

// orgByID is OrganizationService.get_by_id.
func (s pgStore) orgByID(ctx context.Context, id uuid.UUID) (*organization, error) {
	return scanOrganization(s.Pool.QueryRow(ctx, `SELECT `+orgColumns+` FROM organizations WHERE id = $1`, id))
}

// isOrganizationPKViolation is a duplicate id on the organizations primary key (SQLSTATE 23505).
func isOrganizationPKViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "organizations_pkey"
}

// orgBySlug is OrganizationService.get_by_slug (case-insensitive).
func (s pgStore) orgBySlug(ctx context.Context, slug string) (*organization, error) {
	return scanOrganization(s.Pool.QueryRow(ctx,
		`SELECT `+orgColumns+` FROM organizations WHERE lower(slug) = $1`, pythonparity.Lower(slug)))
}

// listOrganizations is OrganizationService.list_all.
func (s pgStore) listOrganizations(ctx context.Context, limit, offset int, activeOnly bool) ([]*organization, error) {
	query := `SELECT ` + orgColumns + ` FROM organizations`
	if activeOnly {
		query += ` WHERE is_active = true`
	}
	query += ` ORDER BY created_at DESC LIMIT $1 OFFSET $2`
	rows, err := s.Pool.Query(ctx, query, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*organization
	for rows.Next() {
		org, err := scanOrganization(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, org)
	}
	return out, rows.Err()
}

// insertOrganization is OrganizationService.create (slug uniqueness resolved
// by the caller before calling this, matching the Python service's own
// get_by_slug-then-suffix dance).
func (s pgStore) insertOrganization(ctx context.Context, org *organization) error {
	return s.insertOrganizationTx(ctx, s.Pool, org)
}

// insertOrganizationTx is insertOrganization over an explicit Execer (a
// *pgxpool.Pool or a pgx.Tx) -- createOrganization uses this with a tx so
// the org row and its owner membership commit atomically, matching
// OrganizationService.create's one SQLAlchemy session (session.add(org);
// flush; membership_svc.add_member(...) in the SAME session -- both
// durable only when the router's own session.commit() runs, never
// separately).
func (s pgStore) insertOrganizationTx(ctx context.Context, exec pgExecer, org *organization) error {
	now := s.now().UTC()
	org.CreatedAt, org.UpdatedAt = now, now
	settings := org.Settings
	if len(settings) == 0 {
		settings = []byte("{}")
	}
	_, err := exec.Exec(ctx, `
INSERT INTO organizations (id, slug, name, description, settings, tier, managed_by, is_active, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		org.ID, org.Slug, org.Name, org.Description, settings, org.Tier, org.ManagedBy, org.IsActive, org.CreatedAt, org.UpdatedAt)
	return err
}

// pgExecer is the Exec/QueryRow surface both *pgxpool.Pool and pgx.Tx
// satisfy -- the same Execer-generalization shape internal/api/audit
// already uses, so a store method can run standalone or inside a caller's
// transaction without two hand-duplicated bodies.
type pgExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// orgUpdate is OrganizationUpdate: a nil field leaves the column unchanged.
type orgUpdate struct {
	Name        *string
	Description *string
	Settings    []byte
	Tier        *string
	IsActive    *bool
}

// updateOrganization is OrganizationService.update, minus the license-tier
// sync side effect (org_licenses is out of this route's scope; a tier
// change here does not touch OrgLicense -- see RISK-NOTES).
func (s pgStore) updateOrganization(ctx context.Context, id uuid.UUID, patch orgUpdate, authActive orgAuthStateFunc) (*organization, error) {
	var tx pgx.Tx
	var existing *organization
	var err error
	if authActive != nil {
		// With an auth state hook the row is locked first, and auth is read while the lock is held: the writes of
		// two PATCHes of one organization are ordered by the lock, so the last write read auth last. NO KEY UPDATE
		// lets foreign key checks through during the re-read.
		tx, err = s.Pool.Begin(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		existing, err = scanOrganization(tx.QueryRow(ctx, `SELECT `+orgColumns+` FROM organizations WHERE id = $1 FOR NO KEY UPDATE`, id))
	} else {
		existing, err = s.orgByID(ctx, id)
	}
	if err != nil || existing == nil {
		return existing, err
	}
	name, description, tier, isActive := existing.Name, existing.Description, existing.Tier, existing.IsActive
	settings := existing.Settings
	if patch.Name != nil {
		name = *patch.Name
	}
	if patch.Description != nil {
		description = patch.Description
	}
	if patch.Settings != nil {
		settings = patch.Settings
	}
	managedBy := existing.ManagedBy
	tierChanged := patch.Tier != nil && *patch.Tier != existing.Tier
	if patch.Tier != nil {
		tier = *patch.Tier
		if tier != "community" {
			managedBy = "manual"
		} else {
			managedBy = "stripe"
		}
	}
	if patch.IsActive != nil {
		isActive = *patch.IsActive
	}
	if authActive != nil {
		if isActive, err = authActive(ctx); err != nil {
			return nil, err
		}
	}
	now := s.now().UTC()

	if tx == nil {
		tx, err = s.Pool.Begin(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback(ctx) }()
	}

	if _, err := tx.Exec(ctx, `
UPDATE organizations SET name = $2, description = $3, settings = $4, tier = $5, managed_by = $6, is_active = $7, updated_at = $8
WHERE id = $1`, id, name, description, settings, tier, managedBy, isActive, now); err != nil {
		return nil, err
	}
	// OrganizationService.update's _sync_license_tier: on an ACTUAL tier
	// change (not merely a patch that repeats the current tier), an
	// existing org_licenses row is kept in lockstep -- tier resolution
	// gives OrgLicense precedence when a row exists, so an admin tier
	// change that skips this would leave the org enforced at the OLD tier.
	// No row means nothing to sync (resolution falls back to
	// Organization.tier); this never INSERTs a license row.
	if tierChanged {
		if _, err := tx.Exec(ctx,
			`UPDATE org_licenses SET tier = $2, managed_by = $3, updated_at = $4 WHERE org_id = $1`,
			id, tier, managedBy, now); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.orgByID(ctx, id)
}

// updateOrganizationTier is updateOrganization while auth-service owns the organization writes (AUTH_ORG_WRITES_OWNED):
// name, description and settings went to auth-service and is_active to its suspend or reactivate, so the PATCH's own
// write is a tier change only. It records an admin tier intent (the tier and the managed_by it implies) and the
// org_licenses lockstep in one transaction, against the tier columns as the pending intents leave them, then delivers
// the organization's intents. A nil tier, or the effective one, records nothing. The answer is the row read after,
// with the PATCH's tier once auth-service answered the intent it selected (the same delivery can apply a later intent
// of the organization after it), and the stored tier while that intent waits for the loop. An intent auth-service
// refuses is errTierNotApplied.
func (s pgStore) updateOrganizationTier(ctx context.Context, id uuid.UUID, tier *string, intents TierIntentDelivery) (*organization, error) {
	if tier == nil {
		return s.orgByID(ctx, id)
	}
	seq, found, err := s.recordAdminTierIntent(ctx, id, *tier)
	if err != nil || !found {
		return nil, err
	}
	applied := false
	if seq != 0 && intents != nil {
		outcome, err := intents.Deliver(ctx, id, seq)
		switch {
		case err != nil:
			return nil, err
		case outcome == tierintent.DeadLettered:
			return nil, errTierNotApplied
		}
		applied = outcome == tierintent.Applied
	}
	org, err := s.orgByID(ctx, id)
	if applied && org != nil {
		// seq folds to *tier (recordAdminTierIntent); a later intent the same delivery applied is not this answer.
		org.Tier = *tier
	}
	return org, err
}

// slugify is users.py's _slugify: lowercase, strip, drop everything but
// word/space/hyphen, collapse runs of hyphen/space to one hyphen, cap 50.
// slugify is users.py's _slugify:
//
//	slug = name.lower().strip()
//	slug = re.sub(r"[^\w\s-]", "", slug)
//	slug = re.sub(r"[-\s]+", "-", slug)
//	return slug[:50]
//
// Python's `\w` (Unicode mode, the default) is NOT ASCII-only: it matches
// every Letter and Number Unicode category plus underscore -- verified
// live against the installed re module. A live round found Go keeping
// only ASCII letters/digits, dropping a name like "Café 東京" to "caf".
// `slug[:50]` slices by CODE POINT, not byte, so the truncation below
// works on a []rune.
func slugify(name string) string {
	// name.lower() is CPython's Unicode-aware str.lower(), not
	// strings.ToLower (which diverges on e.g. U+0130) -- see
	// pythonparity.Lower's own doc comment.
	lowered := pythonparity.Strip(pythonparity.Lower(name))
	var kept strings.Builder
	for _, r := range lowered {
		if r == '_' || r == '-' || pythonparity.IsSpace(r) || unicode.IsLetter(r) || unicode.IsNumber(r) {
			kept.WriteRune(r)
		}
	}
	fields := strings.FieldsFunc(kept.String(), func(r rune) bool { return r == '-' || pythonparity.IsSpace(r) })
	slug := []rune(strings.Join(fields, "-"))
	if len(slug) > 50 {
		slug = slug[:50]
	}
	return string(slug)
}

// membership is users.py's Membership row.
type membership struct {
	ID          uuid.UUID
	OrgID       uuid.UUID
	UserID      uuid.UUID
	Role        string
	InvitedByID *uuid.UUID
	JoinedAt    *time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

const membershipColumns = `id, org_id, user_id, role, invited_by_id, joined_at, created_at, updated_at`

func scanMembership(row pgx.Row) (*membership, error) {
	var m membership
	err := row.Scan(&m.ID, &m.OrgID, &m.UserID, &m.Role, &m.InvitedByID, &m.JoinedAt, &m.CreatedAt, &m.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// membershipByOrgUser is MembershipService.get_membership.
func (s pgStore) membershipByOrgUser(ctx context.Context, orgID, userID uuid.UUID) (*membership, error) {
	return scanMembership(s.Pool.QueryRow(ctx,
		`SELECT `+membershipColumns+` FROM memberships WHERE org_id = $1 AND user_id = $2`, orgID, userID))
}

// listMemberships is MembershipService.list_members.
func (s pgStore) listMemberships(ctx context.Context, orgID uuid.UUID, role *string) ([]*membership, error) {
	query := `SELECT ` + membershipColumns + ` FROM memberships WHERE org_id = $1`
	args := []any{orgID}
	if role != nil {
		query += ` AND role = $2`
		args = append(args, *role)
	}
	query += ` ORDER BY created_at`
	rows, err := s.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*membership
	for rows.Next() {
		m, err := scanMembership(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// memberWithUser is a membership row plus the display fields of its user.
// Both are nil when the user row is absent or the stored value is blank.
type memberWithUser struct {
	membership
	UserName  *string
	UserEmail *string
}

// listMembersWithUsersQuery reads users only through a membership row of the
// requested organisation (m.org_id = $1), so a user of another organisation
// is never served here.
const listMembersWithUsersQuery = `SELECT m.id, m.org_id, m.user_id, m.role, m.invited_by_id, m.joined_at, m.created_at, m.updated_at,
	u.full_name, u.email
FROM memberships m
LEFT JOIN users u ON u.id = m.user_id
WHERE m.org_id = $1`

func (s pgStore) listMembersWithUsers(ctx context.Context, orgID uuid.UUID, role *string) ([]*memberWithUser, error) {
	query := listMembersWithUsersQuery
	args := []any{orgID}
	if role != nil {
		query += ` AND m.role = $2`
		args = append(args, *role)
	}
	query += ` ORDER BY m.created_at`
	rows, err := s.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*memberWithUser
	for rows.Next() {
		var m memberWithUser
		if err := rows.Scan(&m.ID, &m.OrgID, &m.UserID, &m.Role, &m.InvitedByID, &m.JoinedAt, &m.CreatedAt, &m.UpdatedAt, &m.UserName, &m.UserEmail); err != nil {
			return nil, err
		}
		out = append(out, &m)
	}
	return out, rows.Err()
}

// insertMembership is MembershipService.add_member. Returns a distinct
// sentinel error when the pair already has a membership row.
var errMembershipExists = errors.New("user is already a member of this organization")

func (s pgStore) insertMembership(ctx context.Context, orgID, userID uuid.UUID, role string, invitedByID *uuid.UUID) (*membership, error) {
	return s.insertMembershipTx(ctx, s.Pool, orgID, userID, role, invitedByID)
}

// insertMembershipTx is insertMembership over an explicit Execer -- see
// insertOrganizationTx's doc comment for why createOrganization needs this.
func (s pgStore) insertMembershipTx(ctx context.Context, exec pgExecer, orgID, userID uuid.UUID, role string, invitedByID *uuid.UUID) (*membership, error) {
	existing, err := scanMembership(exec.QueryRow(ctx,
		`SELECT `+membershipColumns+` FROM memberships WHERE org_id = $1 AND user_id = $2`, orgID, userID))
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, errMembershipExists
	}
	now := s.now().UTC()
	m := &membership{ID: uuid.New(), OrgID: orgID, UserID: userID, Role: role, InvitedByID: invitedByID,
		JoinedAt: &now, CreatedAt: now, UpdatedAt: now}
	_, err = exec.Exec(ctx, `
INSERT INTO memberships (id, org_id, user_id, role, invited_by_id, joined_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		m.ID, m.OrgID, m.UserID, m.Role, m.InvitedByID, m.JoinedAt, m.CreatedAt, m.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return m, nil
}

// validMemberRoles is MemberRole's values.
var validMemberRoles = map[string]bool{"owner": true, "admin": true, "member": true, "viewer": true}

var errInvalidRole = errors.New("invalid role")

// updateMembershipRole is MembershipService.update_role. A same-role change
// writes nothing. Demoting an owner counts the organization's owners with
// their rows locked (ownerCountLocked), so two concurrent demotes cannot both
// pass the last-owner check.
func (s pgStore) updateMembershipRole(ctx context.Context, orgID, userID uuid.UUID, role string) (*membership, error) {
	existing, err := s.membershipByOrgUser(ctx, orgID, userID)
	if err != nil || existing == nil {
		return existing, err
	}
	if !validMemberRoles[role] {
		return nil, errInvalidRole
	}
	if existing.Role == role {
		return existing, nil
	}
	if existing.Role == "owner" {
		owners, err := s.ownerCountLocked(ctx, orgID)
		if err != nil {
			return nil, err
		}
		if owners <= 1 {
			return nil, errLastOwnerDemote
		}
		if existing, err = s.membershipByOrgUser(ctx, orgID, userID); err != nil || existing == nil {
			return existing, err
		}
		if existing.Role == role {
			return existing, nil
		}
	}
	now := s.now().UTC()
	_, err = s.Pool.Exec(ctx, `UPDATE memberships SET role = $3, updated_at = $4 WHERE org_id = $1 AND user_id = $2`,
		orgID, userID, role, now)
	if err != nil {
		return nil, err
	}
	existing.Role, existing.UpdatedAt = role, now
	return existing, nil
}

// ownerCountLocked counts the organization's owners and locks their rows
// (FOR UPDATE, in id order) until the caller's transaction ends.
func (s pgStore) ownerCountLocked(ctx context.Context, orgID uuid.UUID) (int, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id FROM memberships WHERE org_id = $1 AND role = 'owner' ORDER BY id FOR UPDATE`, orgID)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
	}
	return n, rows.Err()
}

var errLastOwnerDemote = errors.New("cannot demote the last owner of an organization")

var errLastOwner = errors.New("cannot remove the last owner of an organization")

// removeMembership is MembershipService.remove_member: refuses to remove an
// organization's last remaining owner.
func (s pgStore) removeMembership(ctx context.Context, orgID, userID uuid.UUID) (bool, error) {
	existing, err := s.membershipByOrgUser(ctx, orgID, userID)
	if err != nil || existing == nil {
		return false, err
	}
	if existing.Role == "owner" {
		owners, err := s.ownerCountLocked(ctx, orgID)
		if err != nil {
			return false, err
		}
		if owners <= 1 {
			return false, errLastOwner
		}
	}
	// The removed member's refresh tokens for this org end with the
	// membership, in one transaction (D6507); their tokens for other orgs stay.
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `DELETE FROM memberships WHERE org_id = $1 AND user_id = $2`, orgID, userID); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE refresh_tokens SET revoked_at = $3 WHERE user_id = $1 AND org_id = $2 AND revoked_at IS NULL`,
		userID, orgID, s.now().UTC()); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

var errNotAnOwner = errors.New("source user is not an owner")
var errTargetNotMember = errors.New("target user is not a member")

// transferOwnership is MembershipService.transfer_ownership: swaps the
// source owner to admin and the target member to owner. Go's fromUserID is
// resolved server-side (the org's current owner) per team-lead's ruling --
// see the transfer-ownership route's own doc comment for why this diverges
// from the Python path's own {from_user_id} URL segment.
func (s pgStore) transferOwnership(ctx context.Context, tx pgx.Tx, orgID, fromUserID, toUserID uuid.UUID) error {
	var fromRole string
	err := tx.QueryRow(ctx, `SELECT role FROM memberships WHERE org_id = $1 AND user_id = $2`, orgID, fromUserID).Scan(&fromRole)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && fromRole != "owner") {
		return errNotAnOwner
	}
	if err != nil {
		return err
	}
	var toExists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM memberships WHERE org_id = $1 AND user_id = $2)`,
		orgID, toUserID).Scan(&toExists); err != nil {
		return err
	}
	if !toExists {
		return errTargetNotMember
	}
	now := s.now().UTC()
	if _, err := tx.Exec(ctx, `UPDATE memberships SET role = 'admin', updated_at = $3 WHERE org_id = $1 AND user_id = $2`,
		orgID, fromUserID, now); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE memberships SET role = 'owner', updated_at = $3 WHERE org_id = $1 AND user_id = $2`,
		orgID, toUserID, now); err != nil {
		return err
	}
	return nil
}

// currentOwner is the Go-only lookup transfer-ownership needs to resolve
// "the org's current owner" server-side. 0 or >1 owner rows both fail with
// errNotAnOwner (an org must have exactly one owner for the divergence to
// apply cleanly; see the route's doc comment).
func (s pgStore) currentOwner(ctx context.Context, tx pgx.Tx, orgID uuid.UUID) (uuid.UUID, error) {
	rows, err := tx.Query(ctx, `SELECT user_id FROM memberships WHERE org_id = $1 AND role = 'owner'`, orgID)
	if err != nil {
		return uuid.UUID{}, err
	}
	defer rows.Close()
	var owners []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return uuid.UUID{}, err
		}
		owners = append(owners, id)
	}
	if err := rows.Err(); err != nil {
		return uuid.UUID{}, err
	}
	if len(owners) != 1 {
		return uuid.UUID{}, errNotAnOwner
	}
	return owners[0], nil
}

// settingsObject decodes an organizations.settings json column into a
// pyjson.Object (empty object when the column is empty/null).
func settingsObject(raw []byte) (pyjson.Value, error) {
	if len(raw) == 0 {
		return pyjson.NewObject(), nil
	}
	value, err := pyjson.DecodeString(string(raw))
	if err != nil {
		return nil, fmt.Errorf("decode settings: %w", err)
	}
	if value == nil {
		return pyjson.NewObject(), nil
	}
	return value, nil
}
