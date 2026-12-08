package org

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/copyproject"
)

// LockForUpdate takes the organization row FOR UPDATE inside the caller's
// audit.Commit: step 3 of the auth lock order (membership.Store readPairs),
// exclusive, so no membership or invite verb of the organization (they take it
// FOR SHARE) runs until the commit. active is false for a suspended
// organization; a missing one is ErrNotFound.
func (s *Store) LockForUpdate(ctx context.Context, tx audit.TxOps, id uuid.UUID) (active bool, err error) {
	err = tx.QueryRow(ctx, `SELECT disabled_at IS NULL FROM `+s.q+`.organizations WHERE id = $1 FOR UPDATE`, id).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrNotFound
	}
	return active, err
}

// ApplySuspend sets disabled_at inside the caller's audit.Commit, on a row the
// caller locked with LockForUpdate. A suspended organization keeps its
// disabled_at.
func (s *Store) ApplySuspend(ctx context.Context, tx audit.TxOps, id uuid.UUID) error {
	_, err := tx.Exec(ctx, `UPDATE `+s.q+`.organizations SET disabled_at = clock_timestamp(), updated_at = clock_timestamp()
WHERE id = $1 AND disabled_at IS NULL`, id)
	return err
}

// ApplyFreeSlug frees a deprovisioned organization's slug inside the deprovision's audit.Commit, on a row the caller
// locked with LockForUpdate: the row takes copyproject.DeletedOrganizationSlug, so a new organization may take the
// name and slug. freed is false when the row holds that form already.
func (s *Store) ApplyFreeSlug(ctx context.Context, tx audit.TxOps, id uuid.UUID) (freed bool, err error) {
	tag, err := tx.Exec(ctx, `UPDATE `+s.q+`.organizations SET slug = $2, updated_at = clock_timestamp()
WHERE id = $1 AND slug <> $2`, id, copyproject.DeletedOrganizationSlug(id))
	return tag.RowsAffected() == 1, err
}

// SlugFreedEvent is the organization.updated event of a freed slug. The freed form is outside the wire slug pattern,
// so the event carries no slug, as a rename carries none.
func SlugFreedEvent(id uuid.UUID) audit.OutboxEvent { return eventFor(verbRename, id, "") }

// SuspendedEvent is the organization.suspended provisioning event.
func SuspendedEvent(id uuid.UUID) audit.OutboxEvent { return eventFor(verbSuspend, id, "") }

// ApplyPublicInactive sets go-api's public.organizations is_active false inside the deprovision's audit.Commit, on a row
// the caller locked with LockForUpdate, when the store owns the organization writes (AUTH_ORG_WRITES_OWNED); off, it
// does nothing. A row already inactive, or no public row, is left as it is.
func (s *Store) ApplyPublicInactive(ctx context.Context, tx audit.TxOps, id uuid.UUID) error {
	return s.applyPublicActive(ctx, tx, id, false)
}

// applyPublicActive writes go-api's public.organizations is_active (and updated_at) to active when the store owns the
// organization writes and the row holds the other value; off, it writes nothing.
func (s *Store) applyPublicActive(ctx context.Context, tx audit.TxOps, id uuid.UUID, active bool) error {
	if !s.orgWritesOwned {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE public.organizations SET is_active = $2, updated_at = clock_timestamp()
WHERE id = $1 AND is_active IS DISTINCT FROM $2`, id, active)
	return err
}
