package admin

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/pythonparity"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// fullUser is users.py's User row (the shape _user_response reads).
type fullUser struct {
	ID             uuid.UUID
	Email          string
	Username       *string
	PasswordHash   *string
	FullName       *string
	AvatarURL      *string
	AuthProvider   *string
	AuthProviderID *string
	IsActive       bool
	IsVerified     bool
	IsSuperuser    bool
	TokenVersion   int
	LastLoginAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

const fullUserColumns = `id, email, username, password_hash, full_name, avatar_url, auth_provider, auth_provider_id, is_active, is_verified, is_superuser, token_version, last_login_at, created_at, updated_at`

// userColumns is fullUserColumns (prefixed with alias when it is set), with
// is_superuser read by the platform roles switch as the admin users view shows
// it: the stored holding (policy.PlatformRoleRead.StoredSuperuser), never a decision.
func (s pgStore) userColumns(alias string) (string, error) {
	columns, superuser, id := fullUserColumns, "is_superuser", "users.id"
	if alias != "" {
		columns, superuser, id = prefixColumns(alias, fullUserColumns), alias+".is_superuser", alias+".id"
	}
	expr, err := s.platformRoles().StoredSuperuser(superuser, id)
	if err != nil {
		return "", err
	}
	return strings.Replace(columns, superuser+", ", expr+", ", 1), nil
}

func scanFullUser(row pgx.Row) (*fullUser, error) {
	var u fullUser
	err := row.Scan(&u.ID, &u.Email, &u.Username, &u.PasswordHash, &u.FullName, &u.AvatarURL,
		&u.AuthProvider, &u.AuthProviderID, &u.IsActive, &u.IsVerified, &u.IsSuperuser, &u.TokenVersion,
		&u.LastLoginAt, &u.CreatedAt, &u.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &u, nil
}

// fullUserByID is UserService.get_by_id.
func (s pgStore) fullUserByID(ctx context.Context, id uuid.UUID) (*fullUser, error) {
	columns, err := s.userColumns("")
	if err != nil {
		return nil, err
	}
	return scanFullUser(s.Pool.QueryRow(ctx, `SELECT `+columns+` FROM users WHERE id = $1`, id))
}

// userByEmail is UserService.get_by_email (case-insensitive).
func (s pgStore) userByEmail(ctx context.Context, email string) (*fullUser, error) {
	columns, err := s.userColumns("")
	if err != nil {
		return nil, err
	}
	return scanFullUser(s.Pool.QueryRow(ctx, `SELECT `+columns+` FROM users WHERE lower(email) = $1`, pythonparity.Lower(email)))
}

// userByUsername is UserService.get_by_username (case-insensitive).
func (s pgStore) userByUsername(ctx context.Context, username string) (*fullUser, error) {
	columns, err := s.userColumns("")
	if err != nil {
		return nil, err
	}
	return scanFullUser(s.Pool.QueryRow(ctx, `SELECT `+columns+` FROM users WHERE lower(username) = $1`, pythonparity.Lower(username)))
}

// actorUser is the acting user's row as an actor-only lookup reads it: no
// is_superuser, because authority comes from the principal, never this row.
type actorUser struct {
	ID           uuid.UUID
	PasswordHash *string
}

const actorUserColumns = `id, password_hash`

func scanActorUser(row pgx.Row) (*actorUser, error) {
	var u actorUser
	err := row.Scan(&u.ID, &u.PasswordHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &u, nil
}

// actorByEmail is UserService.get_by_email (case-insensitive) for the acting user.
func (s pgStore) actorByEmail(ctx context.Context, email string) (*actorUser, error) {
	return scanActorUser(s.Pool.QueryRow(ctx, `SELECT `+actorUserColumns+` FROM users WHERE lower(email) = $1`, pythonparity.Lower(email)))
}

// listUsersFilter is list_users' shared WHERE clause (active_only + search
// over email/username/full_name), applied by both list_all and list_by_org.
type listUsersFilter struct {
	Limit, Offset int
	ActiveOnly    bool
	Search        *string
}

func (f listUsersFilter) whereActiveAndSearch(nextParam int) (clause string, args []any) {
	if f.ActiveOnly {
		clause += ` AND u.is_active = true`
	}
	if f.Search != nil {
		pattern := "%" + pythonparity.Lower(*f.Search) + "%"
		clause += ` AND (lower(u.email) LIKE $` + itoa(nextParam) +
			` OR lower(coalesce(u.username, '')) LIKE $` + itoa(nextParam) +
			` OR lower(coalesce(u.full_name, '')) LIKE $` + itoa(nextParam) + `)`
		args = append(args, pattern)
	}
	return clause, args
}

func itoa(n int) string {
	// small, local: avoids importing strconv just for this one call site
	// pattern repeated across two queries.
	digits := "0123456789"
	if n == 0 {
		return "0"
	}
	out := make([]byte, 0, 4)
	for n > 0 {
		out = append([]byte{digits[n%10]}, out...)
		n /= 10
	}
	return string(out)
}

// listAllUsers is UserService.list_all.
func (s pgStore) listAllUsers(ctx context.Context, f listUsersFilter) ([]*fullUser, error) {
	where, args := f.whereActiveAndSearch(3)
	columns, err := s.userColumns("u")
	if err != nil {
		return nil, err
	}
	query := `SELECT ` + columns + ` FROM users u WHERE true` + where +
		` ORDER BY u.created_at DESC LIMIT $1 OFFSET $2`
	args = append([]any{f.Limit, f.Offset}, args...)
	return s.queryUsers(ctx, query, args...)
}

// listUsersByOrg is UserService.list_by_org.
func (s pgStore) listUsersByOrg(ctx context.Context, orgID uuid.UUID, f listUsersFilter) ([]*fullUser, error) {
	where, args := f.whereActiveAndSearch(4)
	columns, err := s.userColumns("u")
	if err != nil {
		return nil, err
	}
	query := `SELECT ` + columns + ` FROM users u
JOIN memberships m ON m.user_id = u.id
WHERE m.org_id = $3` + where + ` ORDER BY u.created_at DESC LIMIT $1 OFFSET $2`
	args = append([]any{f.Limit, f.Offset, orgID}, args...)
	return s.queryUsers(ctx, query, args...)
}

func (s pgStore) queryUsers(ctx context.Context, query string, args ...any) ([]*fullUser, error) {
	rows, err := s.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*fullUser
	for rows.Next() {
		u, err := scanFullUser(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

func prefixColumns(alias, columns string) string {
	parts := strings.Split(columns, ", ")
	for i, p := range parts {
		parts[i] = alias + "." + p
	}
	return strings.Join(parts, ", ")
}

// userCreateInput is UserCreate's fields, already validated by pybody.
type userCreateInput struct {
	Email, Username, FullName, AuthProvider, AuthProviderID *string
	PasswordHash                                            *string
	IsVerified, IsSuperuser                                 bool
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// userUpdate is UserUpdate: a nil field leaves the column unchanged.
type userUpdate struct {
	Email, Username, FullName, AvatarURL *string
	IsActive, IsVerified, IsSuperuser    *bool
}
