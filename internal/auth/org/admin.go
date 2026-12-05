package org

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/platform/tierfold"
)

// ErrTierInvalid refuses a tier apply outside the billing tiers, the managed_by values or the sources.
var ErrTierInvalid = errors.New("org: the tier apply names an unknown tier, managed_by or source")

// The billing tiers and managed_by values go-api writes to public.organizations (internal/api/billing bodies.go and
// the admin PATCH).
var (
	tiers     = []string{"community", "team", "enterprise"}
	managedBy = []string{"stripe", "manual"}
)

// The sources of a tier apply: a Stripe webhook (tier only; an organization managed manually keeps its tier) or the
// platform admin PATCH (tier and managed_by).
const (
	TierSourceStripe = tierfold.SourceStripe
	TierSourceAdmin  = tierfold.SourceAdmin
)

// AdminPatch is the platform admin PATCH of go-api's public.organizations row, minus tier and is_active (tier goes by
// ApplyTier, is_active by suspend and reactivate). A nil field keeps the stored value; Settings is the JSON object's
// text as go-api encodes it.
type AdminPatch struct {
	Name        *string
	Description *string
	Settings    []byte
}

// StoredAdmin is the admin columns the row holds after the write.
type StoredAdmin struct {
	Name        string
	Description *string
	Settings    string
}

// TierApply is one tier intent. IntentSeq increases per organization; an intent at or below the last applied one is
// stale and writes nothing.
type TierApply struct {
	Tier      string
	ManagedBy *string
	Source    string
	IntentSeq int64
}

// StoredTier is the tier columns the row holds after the apply, and the last applied intent.
type StoredTier struct {
	Tier      string
	ManagedBy string
	IntentSeq int64
}

// ValidateTierApply refuses an unknown tier, managed_by or source, a managed_by on a Stripe apply, an admin apply
// without one, and an intent sequence below 1.
func ValidateTierApply(in TierApply) error {
	switch {
	case !slices.Contains(tiers, in.Tier), in.IntentSeq < 1:
		return ErrTierInvalid
	case in.Source == TierSourceStripe:
		if in.ManagedBy != nil {
			return ErrTierInvalid
		}
	case in.Source == TierSourceAdmin:
		if in.ManagedBy == nil || !slices.Contains(managedBy, *in.ManagedBy) {
			return ErrTierInvalid
		}
	default:
		return ErrTierInvalid
	}
	return nil
}

// UpdateAdminAuthorized writes the name, description and settings of go-api's public.organizations row
// (AUTH_ORG_WRITES_OWNED) in one commit with the audit row and the organization's revision. authz runs after the auth
// row lock and before any read of the public row. A write that changes nothing answers changed false and writes nothing.
// ErrNotFound is an organization with no auth row or no public row.
func (s *Store) UpdateAdminAuthorized(ctx context.Context, id uuid.UUID, p AdminPatch, ifRevision *int64, a Actor, authz Authorize) (StoredAdmin, bool, error) {
	var err error
	switch {
	case p.Name == nil && p.Description == nil && p.Settings == nil:
		err = ErrProfileEmpty
	case p.Name != nil:
		err = ValidateProfileName(*p.Name)
	}
	if err == nil && authz == nil {
		err = ErrDenied
	}
	if err != nil {
		s.record(ctx, verbAdminUpdate, err)
		return StoredAdmin{}, false, err
	}
	var stored StoredAdmin
	ev := auditFor(verbAdminUpdate, id, a, "", "")
	ev.Attributes["changed_fields"] = adminFields(p)
	changed, err := s.runChanged(ctx, verbAdminUpdate, audit.Mutation{
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			if err := s.lockAuthorized(ctx, tx, id, ifRevision, authz); err != nil {
				return err
			}
			err := tx.QueryRow(ctx, `SELECT name, description, settings::text FROM public.organizations WHERE id = $1 FOR UPDATE`, id).
				Scan(&stored.Name, &stored.Description, &stored.Settings)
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
			if p.Settings != nil {
				next.Settings = string(p.Settings)
			}
			if next.Name == stored.Name && sameText(next.Description, stored.Description) && next.Settings == stored.Settings {
				return nil
			}
			at, err := s.touch(ctx, tx, id)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE public.organizations SET name = $2, description = $3, settings = $4::json, updated_at = $5 WHERE id = $1`,
				id, next.Name, next.Description, next.Settings, at); err != nil {
				return err
			}
			stored = next
			return nil
		},
		Audit:  ev,
		Events: []audit.OutboxEvent{eventFor(verbAdminUpdate, id, "")},
	})
	if err != nil {
		return StoredAdmin{}, false, err
	}
	return stored, changed, nil
}

// ApplyTier applies one tier intent to go-api's public.organizations row (AUTH_ORG_WRITES_OWNED), in one commit with
// the audit row and the organization's revision. The caller is the go-api workload: there is no human actor. An intent
// at or below auth.organizations.tier_intent_seq is stale: applied false, nothing written. A newer intent records its
// sequence; it writes the tier (a Stripe apply on an organization managed manually keeps the tier, as go-api's webhook
// does) and, from the admin source, managed_by. changed says whether the public row changed. A suspended organization
// is written, as go-api's own writers write it.
func (s *Store) ApplyTier(ctx context.Context, id uuid.UUID, in TierApply, a Actor) (stored StoredTier, applied, changed bool, err error) {
	if err := ValidateTierApply(in); err != nil {
		s.record(ctx, verbTierApply, err)
		return StoredTier{}, false, false, err
	}
	ev := auditFor(verbTierApply, id, a, "", "")
	_, err = s.runChanged(ctx, verbTierApply, audit.Mutation{
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			applied, changed = false, false
			delete(ev.Attributes, "changed_fields")
			var last *int64
			err := tx.QueryRow(ctx, `SELECT tier_intent_seq FROM `+s.q+`.organizations WHERE id = $1 FOR UPDATE`, id).Scan(&last)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			if err != nil {
				return err
			}
			err = tx.QueryRow(ctx, `SELECT tier, managed_by FROM public.organizations WHERE id = $1 FOR UPDATE`, id).
				Scan(&stored.Tier, &stored.ManagedBy)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			if err != nil {
				return err
			}
			if last != nil {
				stored.IntentSeq = *last
				if in.IntentSeq <= *last {
					return nil
				}
			}
			next := stored
			next.IntentSeq = in.IntentSeq
			intentManagedBy := ""
			if in.ManagedBy != nil {
				intentManagedBy = *in.ManagedBy
			}
			next.Tier, next.ManagedBy = tierfold.Apply(stored.Tier, stored.ManagedBy, in.Source, in.Tier, intentManagedBy)
			if in.Source != TierSourceAdmin && stored.ManagedBy == "manual" { // PLANT C2-3: a copy in auth ApplyTier
				next.Tier = stored.Tier
			}
			var at time.Time
			if err := tx.QueryRow(ctx, `UPDATE `+s.q+`.organizations SET tier_intent_seq = $2, updated_at = clock_timestamp() WHERE id = $1
RETURNING updated_at`, id, in.IntentSeq).Scan(&at); err != nil {
				return err
			}
			applied = true
			if next.Tier != stored.Tier || next.ManagedBy != stored.ManagedBy {
				ev.Attributes["changed_fields"] = tierFields(stored, next)
				if _, err := tx.Exec(ctx, `UPDATE public.organizations SET tier = $2, managed_by = $3, updated_at = $4 WHERE id = $1`,
					id, next.Tier, next.ManagedBy, at); err != nil {
					return err
				}
				changed = true
			}
			stored = next
			return nil
		},
		Audit:  ev,
		Events: []audit.OutboxEvent{eventFor(verbTierApply, id, "")},
	})
	if err != nil {
		return StoredTier{}, false, false, err
	}
	return stored, applied, changed, nil
}

func adminFields(p AdminPatch) []string {
	fields := []string{}
	if p.Name != nil {
		fields = append(fields, "display_name")
	}
	if p.Description != nil {
		fields = append(fields, "description")
	}
	if p.Settings != nil {
		fields = append(fields, "settings")
	}
	return fields
}

func tierFields(stored, next StoredTier) []string {
	fields := []string{}
	if next.Tier != stored.Tier {
		fields = append(fields, "tier")
	}
	if next.ManagedBy != stored.ManagedBy {
		fields = append(fields, "managed_by")
	}
	return fields
}
