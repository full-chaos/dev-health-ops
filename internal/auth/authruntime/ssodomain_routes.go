package authruntime

import (
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/ssodomainproof"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// The start-log reasons of the SSO domain proof routes when none is mounted (a missing row is
// authapi.ProvisioningRowReason).
const (
	ssoDomainReasonOff                 = "sso_domain_proof_switch_off"
	ssoDomainReasonMembershipRoutesOff = "membership_routes_off"
	ssoDomainReasonNoLimits            = "limits_unavailable"
)

// ssoDomainProofRoutes builds the SSO domain proof routes. They mount only with AUTH_SSO_DOMAIN_PROOFS,
// AUTH_MEMBERSHIP_ROUTES, the shared limits (built only for the session routes) and their endpoint-profile rows. The
// switch is read first: off, nothing else is read and nothing is built, so the switch adds no start dependency. A
// missing gate is no start refusal: the one INFO line "sso domain proof routes" says how many are mounted and, when none
// is, why.
func ssoDomainProofRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload, limits *authapi.Limits) ([]httpapi.Route, error) {
	if !cfg.SSODomainProofs {
		logSSODomainMount(logger, 0, "reason", ssoDomainReasonOff)
		return nil, nil
	}
	if !cfg.Provisioning.Routes {
		logSSODomainMount(logger, 0, "reason", ssoDomainReasonMembershipRoutesOff)
		return nil, nil
	}
	if limits == nil {
		logSSODomainMount(logger, 0, "reason", ssoDomainReasonNoLimits)
		return nil, nil
	}
	routes, err := authapi.SSODomainProofRoutes(authapi.ProvisioningDeps{
		Users: pgUsers(cfg, pool, schema), Reader: pool, Organizations: identities, Workload: workload, Logger: logger,
		ProfileRows: provisioningProfileRows,
	}, authapi.SSODomainProofDeps{
		Proofs: ssodomainproof.Store{Pool: pool, Schema: schema}, Resolver: ssodomainproof.NewProductionResolver(), Random: rand.Reader, Limits: limits,
	})
	if err != nil {
		return nil, err
	}
	var missing *authapi.ProvisioningRowError
	if len(routes) == 0 && errors.As(authapi.SSODomainRowsError(provisioningProfileRows), &missing) {
		logSSODomainMount(logger, 0, append([]any{"reason", missing.DependencyReason()}, missing.DependencyAttrs()...)...)
		return routes, nil
	}
	logSSODomainMount(logger, len(routes))
	return routes, nil
}

// logSSODomainMount writes the SSO domain proof routes' start line: mounted=<n>/<all> and attrs.
func logSSODomainMount(logger *slog.Logger, mounted int, attrs ...any) {
	logger.Info("sso domain proof routes", append([]any{"mounted", fmt.Sprintf("%d/%d", mounted, authapi.SSODomainRouteCount())}, attrs...)...)
}
