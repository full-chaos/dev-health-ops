// Package tierintent is go-api's organization tier intent queue (AUTH_ORG_WRITES_OWNED, CHAOS-14911). While
// auth-service owns the organizations row writes, a tier change (a Stripe webhook, the admin PATCH) is recorded as an
// intent in the writer's own transaction, and the intents of one organization are sent to auth-service's tier-apply
// route oldest first. With the switch off nothing here runs.
package tierintent

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The intent sources auth-service accepts.
const (
	SourceStripe = "stripe"
	SourceAdmin  = "admin"
)

// DB is a transaction of the writer (pgx.Tx satisfies it).
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// State is the organization's tier columns as they will be once its pending intents apply: the organizations row,
// then each undelivered, not dead-lettered intent in sequence order under auth-service's rule (an admin intent sets
// the tier and managed_by; a Stripe intent sets the tier unless managed_by is manual). Found is false with no row.
type State struct {
	Found           bool
	Tier, ManagedBy *string
}

const (
	lockSQL = `SELECT pg_advisory_xact_lock(hashtextextended('org_tier_intent:' || $1::text, 0))`
	// stateSQL reads the organization's row and its pending intents in sequence order, in one statement.
	stateSQL = `SELECT o.managed_by, o.tier,
	COALESCE(array_agg(i.tier ORDER BY i.intent_seq) FILTER (WHERE i.id IS NOT NULL), '{}'),
	COALESCE(array_agg(i.managed_by ORDER BY i.intent_seq) FILTER (WHERE i.id IS NOT NULL), '{}'),
	COALESCE(array_agg(i.source ORDER BY i.intent_seq) FILTER (WHERE i.id IS NOT NULL), '{}')
	FROM organizations o LEFT JOIN organization_tier_intents i
	ON i.org_id = o.id AND i.delivered_at IS NULL AND i.dead_lettered_at IS NULL
	WHERE o.id = $1 GROUP BY o.id`
	recordSQL = `INSERT INTO organization_tier_intents (org_id, intent_seq, tier, managed_by, source, created_at)
	SELECT $1, COALESCE(max(intent_seq), 0) + 1, $2, $3, $4, $5 FROM organization_tier_intents WHERE org_id = $1
	RETURNING intent_seq`
)

// Begin takes the organization's intent lock for the rest of the transaction and reads its effective state. Every
// writer calls it before it reads the tier columns, so its guards and its change test see the intents recorded before
// it, and the sequence it records is the next one.
func Begin(ctx context.Context, db DB, org uuid.UUID) (State, error) {
	if _, err := db.Exec(ctx, lockSQL, org); err != nil {
		return State{}, err
	}
	var managedBy, tier *string
	var tiers, sources []string
	var managed []*string
	switch err := db.QueryRow(ctx, stateSQL, org).Scan(&managedBy, &tier, &tiers, &managed, &sources); {
	case errors.Is(err, pgx.ErrNoRows):
		return State{}, nil
	case err != nil:
		return State{}, err
	}
	s := State{Found: true, Tier: tier, ManagedBy: managedBy}
	for i := range tiers {
		switch {
		case sources[i] == SourceAdmin:
			s.Tier, s.ManagedBy = &tiers[i], managed[i]
		case s.ManagedBy == nil || *s.ManagedBy != "manual":
			s.Tier = &tiers[i]
		}
	}
	return s, nil
}

// Record inserts the organization's next intent in the writer's transaction (after Begin) and returns its sequence.
// managedBy is set by an admin intent only.
func Record(ctx context.Context, db DB, org uuid.UUID, tier string, managedBy *string, source string, now time.Time) (int64, error) {
	var seq int64
	err := db.QueryRow(ctx, recordSQL, org, tier, managedBy, source, now).Scan(&seq)
	return seq, err
}
