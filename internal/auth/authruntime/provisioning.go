package authruntime

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/grant"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/invite"
	"github.com/full-chaos/dev-health-ops/internal/auth/membership"
	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/auth/orgdeprovision"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole"
	"github.com/full-chaos/dev-health-ops/internal/auth/publicread"
	"github.com/full-chaos/dev-health-ops/internal/auth/serviceaccount"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
	"github.com/full-chaos/dev-health-ops/internal/auth/ssoprovider"
	"github.com/full-chaos/dev-health-ops/internal/platform/fernet"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// provisioningProfileRows is the endpoint-profile document the provisioning routes are checked against; nil is the
// document the binary embeds. A test plants another one (the suspend route is mounted only with its row).
var provisioningProfileRows []byte

// provisioningRoutes builds the internal membership, invite and organization
// deprovision routes and, behind the same switch, the internal read routes (each
// mounted only with its endpoint-profile row) when AUTH_MEMBERSHIP_ROUTES is on, and none otherwise.
// Every verb behind them refuses while auth-service does not own users. They
// take the session issue route's workload path (nil refuses workload tokens).
// A membership removal ends the member's sessions of the organization, and an
// organization suspend or deprovision every session of the organization, through
// sessions, in the verb's transaction.
func provisioningRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload, sessions *session.Store) ([]httpapi.Route, error) {
	if !cfg.Provisioning.Routes {
		return nil, nil
	}
	members, err := membership.New(membership.Config{Pool: pool, Schema: schema, OwnsUsers: cfg.UsersOwned, Sessions: sessions, Logger: logger})
	if err != nil {
		return nil, err
	}
	invites, err := invite.New(invite.Config{Pool: pool, Schema: schema, OwnsUsers: cfg.UsersOwned, Memberships: members,
		Secret: cfg.Provisioning.InviteSecret.Reveal(), AcceptSecrets: cfg.InviteAcceptSecrets(), Logger: logger})
	if err != nil {
		return nil, err
	}
	orgs, err := org.New(provisioningOrgConfig(cfg, pool, schema, sessions, logger))
	if err != nil {
		return nil, err
	}
	deprovision, err := orgdeprovision.New(orgdeprovision.Config{Pool: pool, Schema: schema, Orgs: orgs, Memberships: members,
		Invites: invites, Sessions: sessions, Logger: logger})
	if err != nil {
		return nil, err
	}
	accounts, err := serviceaccount.New(serviceaccount.Config{Pool: pool, Schema: schema, Locks: members, OwnsUsers: cfg.UsersOwned, Logger: logger})
	if err != nil {
		return nil, err
	}
	grants, err := grant.New(grant.Config{Pool: pool, Schema: schema, OwnsUsers: cfg.UsersOwned, Members: members, Logger: logger})
	if err != nil {
		return nil, err
	}
	routes, err := authapi.ProvisioningRoutes(authapi.ProvisioningDeps{
		Users: pgUsers(cfg, pool, schema), Reader: pool, Organizations: identities,
		Memberships: members, Invites: invites, Deprovision: deprovision, Orgs: orgs, ServiceAccounts: accounts, Grants: grants, Workload: workload, Logger: logger, ProfileRows: provisioningProfileRows,
	})
	if err != nil {
		return nil, err
	}
	reader, err := publicread.New(publicread.Config{Querier: pool, AuthSchema: schema.String(), Logger: logger})
	if err != nil {
		return nil, err
	}
	reads, err := authapi.ReadRoutes(authapi.ReadDeps{
		Reads: reader, GrantReads: grants, Workload: workload, Logger: logger, ProfileRows: provisioningProfileRows,
	})
	if err != nil {
		return nil, err
	}
	return append(routes, reads...), nil
}

// usersAdminRoutes builds the user-admin routes go-api calls for its admin users writes while auth-service owns users
// (AUTH_USERS_OWNED), and none otherwise. They are not behind AUTH_MEMBERSHIP_ROUTES: they mount only with their
// endpoint-profile rows (authapi.UsersAdminRoutes), on the provisioning routes' workload path. A missing row is no
// start refusal (product rule 3): the one INFO line "users routes" says how many are mounted and, when none is, why.
func usersAdminRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload) ([]httpapi.Route, error) {
	if !cfg.UsersOwned {
		logUsersAdminMount(logger, 0, "reason", "users_not_owned")
		return nil, nil
	}
	roles, err := platformrole.New(platformrole.Config{Pool: pool, Schema: schema, Logger: logger})
	if err != nil {
		return nil, err
	}
	routes, err := authapi.UsersAdminRoutes(authapi.ProvisioningDeps{
		Users: pgUsers(cfg, pool, schema), Reader: pool, Organizations: identities, Workload: workload, Logger: logger,
		ProfileRows:      provisioningProfileRows,
		UsersAdminStores: authapi.UsersAdminStores{UsersAdmin: identities, PlatformRoles: authapi.PlatformRoleStore{Store: roles}},
	})
	if err != nil {
		return nil, err
	}
	var missing *authapi.ProvisioningRowError
	if len(routes) == 0 && errors.As(authapi.UsersAdminRowsError(provisioningProfileRows), &missing) {
		logUsersAdminMount(logger, 0, append([]any{"reason", missing.DependencyReason()}, missing.DependencyAttrs()...)...)
		return routes, nil
	}
	logUsersAdminMount(logger, len(routes))
	return routes, nil
}

// logUsersAdminMount writes the user-admin routes' start line: mounted=<n>/<all> and attrs.
func logUsersAdminMount(logger *slog.Logger, mounted int, attrs ...any) {
	logger.Info("users routes", append([]any{"mounted", fmt.Sprintf("%d/%d", mounted, authapi.UsersAdminRouteCount())}, attrs...)...)
}

// provisioningOrgConfig is the organization store of the provisioning routes: with AUTH_ORG_WRITES_OWNED its suspend,
// reactivate and deprovision also write go-api's public.organizations is_active.
func provisioningOrgConfig(cfg authconfig.Config, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier, sessions *session.Store,
	logger *slog.Logger) org.Config {
	return org.Config{Pool: pool, Schema: schema, Sessions: sessions, Logger: logger, OrgWritesOwned: cfg.OrgWritesOwned}
}

// goAPIInternalRoutes are the internal routes go-api calls: the provisioning routes (AUTH_MEMBERSHIP_ROUTES) and, apart
// from them, the user-admin routes (AUTH_USERS_OWNED). limits are the shared limits the session routes count with (nil
// when none is built); only the SSO domain proof routes use them here.
func goAPIInternalRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload, sessions *session.Store, limits *authapi.Limits) ([]httpapi.Route, error) {
	provisioning, err := provisioningRoutes(cfg, logger, pool, schema, identities, workload, sessions)
	if err != nil {
		return nil, err
	}
	users, err := usersAdminRoutes(cfg, logger, pool, schema, identities, workload)
	if err != nil {
		return nil, err
	}
	sso, err := ssoProviderRoutes(cfg, logger, pool, schema, identities, workload)
	if err != nil {
		return nil, err
	}
	orgWrites, err := orgWriteRoutes(cfg, logger, pool, schema, identities, workload)
	if err != nil {
		return nil, err
	}
	orgAdminWrites, err := orgAdminWriteRoutes(cfg, logger, pool, schema, identities, workload)
	if err != nil {
		return nil, err
	}
	domains, err := ssoDomainProofRoutes(cfg, logger, pool, schema, identities, workload, limits)
	if err != nil {
		return nil, err
	}
	return append(append(append(append(append(provisioning, users...), sso...), orgWrites...), orgAdminWrites...), domains...), nil
}

// cipherSealer seals a provider secret with the SSO cipher, the one the sign-in routes open it with.
type cipherSealer struct{ cipher fernet.Cipher }

func (s cipherSealer) Seal(plain string) (string, error) {
	return s.cipher.Seal([]byte(plain), time.Now(), rand.Reader)
}

// The start-log reasons of the SSO provider routes when none is mounted (a missing row is authapi.ProvisioningRowReason).
const (
	ssoProviderReasonMembershipRoutesOff = "membership_routes_off"
	ssoProviderReasonNotOwned            = "sso_providers_not_owned"
	ssoProviderReasonCipherUnusable      = "sso_cipher_unusable"
)

// ssoProviderRoutes builds the SSO provider management routes behind AUTH_MEMBERSHIP_ROUTES. They mount only with their
// endpoint-profile rows (authapi.SSOProviderRoutes) and an SSO cipher that opens; an unusable key leaves them off. A
// missing gate is no start refusal (product rule 3): the one line "sso provider routes" says how many are mounted and,
// when none is, why (a WARN for the unusable key, an INFO otherwise).
func ssoProviderRoutes(cfg authconfig.Config, logger *slog.Logger, pool *pgxpool.Pool, schema authschema.ValidatedIdentifier,
	identities *identity.Store, workload *authapi.SessionIssueWorkload) ([]httpapi.Route, error) {
	if !cfg.Provisioning.Routes {
		logSSOProviderMount(logger, slog.LevelInfo, 0, "reason", ssoProviderReasonMembershipRoutesOff)
		return nil, nil
	}
	if !cfg.SSOProvidersOwned {
		logSSOProviderMount(logger, slog.LevelInfo, 0, "reason", ssoProviderReasonNotOwned)
		return nil, nil
	}
	cipher, err := fernet.New(cfg.SSO.EncryptionKey.Reveal(), cfg.SSO.EncryptionSalt)
	if err != nil {
		logSSOProviderMount(logger, slog.LevelWarn, 0, "reason", ssoProviderReasonCipherUnusable)
		return nil, nil
	}
	routes, err := authapi.SSOProviderRoutes(authapi.ProvisioningDeps{
		Users: pgUsers(cfg, pool, schema), Reader: pool, Organizations: identities, Workload: workload, Logger: logger,
		ProfileRows:       provisioningProfileRows,
		SSOProviderStores: authapi.SSOProviderStores{SSOProviders: ssoprovider.Store{Pool: pool, Schema: schema}, SSOSealer: cipherSealer{cipher}},
	})
	if err != nil {
		return nil, err
	}
	var missing *authapi.ProvisioningRowError
	if len(routes) == 0 && errors.As(authapi.SSOProviderRowsError(provisioningProfileRows), &missing) {
		logSSOProviderMount(logger, slog.LevelInfo, 0, append([]any{"reason", missing.DependencyReason()}, missing.DependencyAttrs()...)...)
		return routes, nil
	}
	logSSOProviderMount(logger, slog.LevelInfo, len(routes))
	return routes, nil
}

// logSSOProviderMount writes the SSO provider routes' start line: mounted=<n>/<all> and attrs.
func logSSOProviderMount(logger *slog.Logger, level slog.Level, mounted int, attrs ...any) {
	logger.Log(context.Background(), level, "sso provider routes",
		append([]any{"mounted", fmt.Sprintf("%d/%d", mounted, authapi.SSOProviderRouteCount())}, attrs...)...)
}
