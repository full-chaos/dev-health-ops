// Package tierintent is go-api's organization tier intent queue (AUTH_ORG_WRITES_OWNED, CHAOS-14911). Red stub.
package tierintent

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	SourceStripe = "stripe"
	SourceAdmin  = "admin"
)

type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type State struct {
	Found           bool
	Tier, ManagedBy *string
}

const (
	lockSQL  = `SELECT pg_advisory_xact_lock(hashtextextended('org_tier_intent:' || $1::text, 0))`
	stateSQL = `SELECT o.managed_by, o.tier,
	COALESCE(array_agg(i.tier ORDER BY i.intent_seq) FILTER (WHERE i.id IS NOT NULL), '{}'),
	COALESCE(array_agg(i.managed_by ORDER BY i.intent_seq) FILTER (WHERE i.id IS NOT NULL), '{}'),
	COALESCE(array_agg(i.source ORDER BY i.intent_seq) FILTER (WHERE i.id IS NOT NULL), '{}')
	FROM organizations o LEFT JOIN organization_tier_intents i
	ON i.org_id = o.id AND i.delivered_at IS NULL AND i.dead_lettered_at IS NULL
	WHERE o.id = $1 GROUP BY o.id`
)

// Begin is a red stub: no lock, no read.
func Begin(ctx context.Context, db DB, org uuid.UUID) (State, error) { return State{}, nil }

// Record is a red stub: records nothing.
func Record(ctx context.Context, db DB, org uuid.UUID, tier string, managedBy *string, source string, now time.Time) (int64, error) {
	return 0, nil
}
