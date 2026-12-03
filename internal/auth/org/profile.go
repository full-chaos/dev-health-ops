package org

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/contracts/provisioning"
)

// ErrProfileEmpty refuses a profile write that names no field.
var ErrProfileEmpty = errors.New("org: the profile write names no field")

// ErrProfileNameInvalid refuses a profile name outside go-api's organization name rule (1 to 255 characters, as given).
var ErrProfileNameInvalid = errors.New("org: the profile name is empty or longer than 255 characters")

// maxProfileName is go-api's organization name bound (PATCH /api/v1/orgs/me and the admin PATCH), in code points.
const maxProfileName = 255

// ValidateProfileName applies go-api's organization name rule: 1 to 255 code points, not stripped.
func ValidateProfileName(name string) error {
	if n := utf8.RuneCountInString(name); n < 1 || n > maxProfileName {
		return ErrProfileNameInvalid
	}
	return nil
}

// Profile is a profile write on go-api's public.organizations row. A nil field keeps the stored value.
type Profile struct {
	Name        *string
	Description *string
}

// StoredProfile is the profile the row holds after the write.
type StoredProfile struct {
	Name        string
	Description *string
}

// UpdateProfileAuthorized writes the name and the description of go-api's public.organizations row (AUTH_ORG_WRITES_OWNED)
// in one commit with the audit row and the organization's revision. authz runs after the auth row lock and before any
// read of the public row. A suspended organization is written, as go-api's own PATCH writes it. A write that changes
// nothing answers changed false and writes nothing. ErrNotFound is an organization with no auth row or no public row.
func (s *Store) UpdateProfileAuthorized(ctx context.Context, id uuid.UUID, p Profile, ifRevision *int64, a Actor, authz Authorize) (StoredProfile, bool, error) {
	var err error
	switch {
	case p.Name == nil && p.Description == nil:
		err = ErrProfileEmpty
	case p.Name != nil:
		err = ValidateProfileName(*p.Name)
	}
	if err == nil && authz == nil {
		err = ErrDenied
	}
	if err != nil {
		s.record(ctx, verbProfile, err)
		return StoredProfile{}, false, err
	}
	var stored StoredProfile
	ev := auditFor(verbProfile, id, a, "", "")
	ev.Attributes["changed_fields"] = profileFields(p)
	changed, err := s.runChanged(ctx, verbProfile, audit.Mutation{
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			if err := s.lockAuthorized(ctx, tx, id, ifRevision, authz); err != nil {
				return err
			}
			err := tx.QueryRow(ctx, `SELECT name, description FROM public.organizations WHERE id = $1 FOR UPDATE`, id).
				Scan(&stored.Name, &stored.Description)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			if err != nil {
				return err
			}
			next := stored
			if p.Name != nil {
				next.Name = *p.Name
			}
			if p.Description != nil {
				next.Description = p.Description
			}
			if next.Name == stored.Name && sameText(next.Description, stored.Description) {
				return nil
			}
			at, err := s.touch(ctx, tx, id)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE public.organizations SET name = $2, description = $3, updated_at = $4 WHERE id = $1`,
				id, next.Name, next.Description, at); err != nil {
				return err
			}
			stored = next
			return nil
		},
		Audit:  ev,
		Events: []audit.OutboxEvent{eventFor(verbProfile, id, "")},
	})
	if err != nil {
		return StoredProfile{}, false, err
	}
	return stored, changed, nil
}

// SkipOnboardingIntegrationAuthorized stamps go-api's public.organizations onboarding_integration_skipped_at (and
// updated_at, the same instant) when it is not set yet (AUTH_ORG_WRITES_OWNED), in one commit with the audit row and the
// organization's revision. authz runs after the auth row lock. An organization already stamped answers changed false,
// its stamp, and writes nothing.
func (s *Store) SkipOnboardingIntegrationAuthorized(ctx context.Context, id uuid.UUID, a Actor, authz Authorize) (time.Time, bool, error) {
	if authz == nil {
		s.record(ctx, verbOnboardingSkip, ErrDenied)
		return time.Time{}, false, ErrDenied
	}
	var skippedAt *time.Time
	changed, err := s.runChanged(ctx, verbOnboardingSkip, audit.Mutation{
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			if err := s.lockAuthorized(ctx, tx, id, nil, authz); err != nil {
				return err
			}
			err := tx.QueryRow(ctx, `SELECT onboarding_integration_skipped_at FROM public.organizations WHERE id = $1 FOR UPDATE`, id).
				Scan(&skippedAt)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			if err != nil || skippedAt != nil {
				return err
			}
			at, err := s.touch(ctx, tx, id)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE public.organizations SET onboarding_integration_skipped_at = $2, updated_at = $2 WHERE id = $1`,
				id, at); err != nil {
				return err
			}
			skippedAt = &at
			return nil
		},
		Audit:  auditFor(verbOnboardingSkip, id, a, "", ""),
		Events: []audit.OutboxEvent{eventFor(verbOnboardingSkip, id, "")},
	})
	if err != nil {
		return time.Time{}, false, err
	}
	if skippedAt == nil {
		return time.Time{}, false, ErrNotFound
	}
	return *skippedAt, changed, nil
}

// lockAuthorized takes the auth.organizations row FOR UPDATE (the lock every organization verb takes first), runs authz
// under it and checks ifRevision, as mutateOnce does.
func (s *Store) lockAuthorized(ctx context.Context, tx audit.TxOps, id uuid.UUID, ifRevision *int64, authz Authorize) error {
	var active bool
	err := tx.QueryRow(ctx, `SELECT disabled_at IS NULL FROM `+s.q+`.organizations WHERE id = $1 FOR UPDATE`, id).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if err := authz(ctx, tx, id); err != nil {
		return err
	}
	if ifRevision == nil {
		return nil
	}
	var rev int64
	err = tx.QueryRow(ctx, `SELECT revision FROM `+s.q+`.aggregate_revisions WHERE aggregate_type = 'organization' AND aggregate_id = $1`,
		provisioning.WireID("organization", id.String())).Scan(&rev)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	return checkRevision(rev, ifRevision)
}

// touch stamps the auth.organizations row's updated_at and returns the instant. The auth row is a guarded table, so the
// commit counts the change (a public row alone is not counted) and bumps the organization's revision.
func (s *Store) touch(ctx context.Context, tx audit.TxOps, id uuid.UUID) (time.Time, error) {
	var at time.Time
	err := tx.QueryRow(ctx, `UPDATE `+s.q+`.organizations SET updated_at = clock_timestamp() WHERE id = $1 RETURNING updated_at`, id).Scan(&at)
	return at, err
}

func profileFields(p Profile) []string {
	fields := []string{}
	if p.Name != nil {
		fields = append(fields, "display_name")
	}
	if p.Description != nil {
		fields = append(fields, "description")
	}
	return fields
}

func sameText(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
