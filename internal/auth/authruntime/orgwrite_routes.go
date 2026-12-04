package authruntime

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// The start-log reasons of the organization write routes when none is mounted (a missing row is
// authapi.ProvisioningRowReason).
const (
	orgWriteReasonMembershipRoutesOff = "membership_routes_off"
	orgWriteReasonNotOwned            = "org_writes_not_owned"
)

// orgWriteRoutes builds the organization write routes go-api calls for its profile PATCH and onboarding skip while
// auth-service owns those writes. They mount only with AUTH_MEMBERSHIP_ROUTES, AUTH_ORG_WRITES_OWNED and their
// endpoint-profile rows. A missing gate is no start refusal: the one INFO line "organization write routes" says how many
// are mounted and, when none is, why.
func orgWriteRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload) ([]httpapi.Route, error) {
	if !cfg.Provisioning.Routes {
		logOrgWriteMount(logger, 0, "reason", orgWriteReasonMembershipRoutesOff)
		return nil, nil
	}
	if !cfg.OrgWritesOwned {
		logOrgWriteMount(logger, 0, "reason", orgWriteReasonNotOwned)
		return nil, nil
	}
	writer, err := org.New(org.Config{Pool: pool, Schema: schema, Logger: logger})
	if err != nil {
		return nil, err
	}
	routes, err := authapi.OrgWriteRoutes(authapi.ProvisioningDeps{
		Users: pgUsers(cfg, pool, schema), Reader: pool, Organizations: identities, Workload: workload, Logger: logger,
		ProfileRows: provisioningProfileRows,
	}, writer)
	if err != nil {
		return nil, err
	}
	var missing *authapi.ProvisioningRowError
	if len(routes) == 0 && errors.As(authapi.OrgWriteRowsError(provisioningProfileRows), &missing) {
		logOrgWriteMount(logger, 0, append([]any{"reason", missing.DependencyReason()}, missing.DependencyAttrs()...)...)
		return routes, nil
	}
	logOrgWriteMount(logger, len(routes))
	return routes, nil
}

// logOrgWriteMount writes the organization write routes' start line: mounted=<n>/<all> and attrs.
func logOrgWriteMount(logger *slog.Logger, mounted int, attrs ...any) {
	logger.Info("organization write routes", append([]any{"mounted", fmt.Sprintf("%d/%d", mounted, authapi.OrgWriteRouteCount())}, attrs...)...)
}

// orgAdminWriteRoutes builds the organization admin write routes go-api calls for its platform admin PATCH and its tier
// writes while auth-service owns those writes. They mount only with AUTH_MEMBERSHIP_ROUTES, AUTH_ORG_WRITES_OWNED and
// their own endpoint-profile rows, apart from the profile and onboarding routes. A missing gate is no start refusal: the
// one INFO line "organization admin write routes" says how many are mounted and, when none is, why.
func orgAdminWriteRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload) ([]httpapi.Route, error) {
	if !cfg.Provisioning.Routes {
		logOrgAdminWriteMount(logger, 0, "reason", orgWriteReasonMembershipRoutesOff)
		return nil, nil
	}
	if !cfg.OrgWritesOwned {
		logOrgAdminWriteMount(logger, 0, "reason", orgWriteReasonNotOwned)
		return nil, nil
	}
	writer, err := org.New(org.Config{Pool: pool, Schema: schema, Logger: logger, OrgWritesOwned: cfg.OrgWritesOwned})
	if err != nil {
		return nil, err
	}
	routes, err := authapi.OrgAdminWriteRoutes(authapi.ProvisioningDeps{
		Users: pgUsers(cfg, pool, schema), Reader: pool, Organizations: identities, Workload: workload, Logger: logger,
		ProfileRows: provisioningProfileRows,
	}, writer)
	if err != nil {
		return nil, err
	}
	var missing *authapi.ProvisioningRowError
	if len(routes) == 0 && errors.As(authapi.OrgAdminWriteRowsError(provisioningProfileRows), &missing) {
		logOrgAdminWriteMount(logger, 0, append([]any{"reason", missing.DependencyReason()}, missing.DependencyAttrs()...)...)
		return routes, nil
	}
	logOrgAdminWriteMount(logger, len(routes))
	return routes, nil
}

// logOrgAdminWriteMount writes the organization admin write routes' start line: mounted=<n>/<all> and attrs.
func logOrgAdminWriteMount(logger *slog.Logger, mounted int, attrs ...any) {
	logger.Info("organization admin write routes", append([]any{"mounted", fmt.Sprintf("%d/%d", mounted, authapi.OrgAdminWriteRouteCount())}, attrs...)...)
}
