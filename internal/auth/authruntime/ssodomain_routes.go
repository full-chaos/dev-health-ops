package authruntime

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// Red commit: the builder's names only; it mounts nothing and logs nothing.

const (
	ssoDomainReasonOff                 = "sso_domain_proof_switch_off"
	ssoDomainReasonMembershipRoutesOff = "membership_routes_off"
	ssoDomainReasonNoLimits            = "limits_unavailable"
)

func ssoDomainProofRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload, limits *authapi.Limits) ([]httpapi.Route, error) {
	return nil, nil
}
