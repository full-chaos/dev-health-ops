// Package admin serves dho api's org, user, invite and impersonation admin
// routes (CHAOS-6250, split into CHAOS-6303 impersonation, CHAOS-6304
// users, CHAOS-6305 orgs): api/admin/impersonation.py and
// api/admin/routers/{orgs,users}.py, ported route for route. Every route
// here authenticates and authorizes through internal/api/policy (Guard,
// Scope); this package never re-checks a bearer token or re-derives the
// request's org itself.
//
// This file mounts all three areas: impersonation (CHAOS-6303), users
// (CHAOS-6304), orgs (CHAOS-6305).
package admin

import (
	"context"
	"github.com/full-chaos/dev-health-ops/internal/httpguard"
	"log/slog"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	valkeygo "github.com/valkey-io/valkey-go"

	"github.com/full-chaos/dev-health-ops/internal/api/audit"
	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/llmorgsettings"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// Deps is this area's dependency set, built from the api Service's shared
// Postgres pool, Valkey client and protected-route runtime -- see
// apiservice.Deps's own doc comment for why an area package never opens its
// own pool or client.
type Deps struct {
	Pool   *pgxpool.Pool
	Valkey valkeygo.Client
	Guard  *policy.Guard
	Logger *slog.Logger
	// Now is injectable for tests; nil means time.Now.
	Now func() time.Time
	// ClickHouseDSN is the org-deletion route's analytics-table purge
	// target ("" = not configured; every ClickHouse count/delete is
	// skipped with a warning, matching org_deletion.py's own behavior).
	ClickHouseDSN string
	// ClickHouse is the api's own dedicated login (nil when not
	// configured): the LLM spend route reads llm_token_usage and
	// work_unit_investments with it.
	ClickHouse driver.Conn
	// Decryptor reads provider_oauth_credentials/provider_oauth_revocations'
	// encrypted PagerDuty tokens before the org-deletion route revokes
	// them -- keyed by the same SETTINGS_ENCRYPTION_KEY/SALT every other
	// encrypted-value reader in this repo uses.
	Decryptor providerfoundation.FernetDecryptor
	// PagerDuty is the registered app's OAuth client identity the
	// org-deletion route revokes grants with. A venue test overrides
	// PagerDuty.RevokeURL to point both planes at one fake endpoint.
	PagerDuty providerfoundation.PagerDutyRevokeConfig
	// HTTPDoer is the client the org-deletion route's PagerDuty revoke
	// call uses; nil means a no-redirect client with a 10 s timeout (revokeDoer).
	HTTPDoer providerfoundation.HTTPDoer
	// Write renders every error this area's own middleware writes directly
	// (currently: the keyed rate limiter's 429, CHAOS-6357) -- every other
	// error already renders through httpapi's route-level ErrorWriter, set
	// once at Server construction (apiservice.NewServer). Nil means
	// httpapi.WriteError, which is NOT what a real deployment uses (that is
	// apiservice.WriteError, the Python-wire-shape renderer) -- callers
	// building a real Service always pass it; nil is a test-only default
	// for a case that does not care about the exact body.
	Write httpapi.ErrorWriter
	// Limits is the rate-limit store every limited route in this area counts
	// through: the shared Valkey-backed store in a real deployment (so a limit
	// holds across api replicas), the in-process one otherwise. Nil means an
	// in-process store on Now, for a test that does not care.
	Limits httpapi.CounterStore
	// Invites configures create_org_invite's token signing, accept link and
	// email sender; see InviteConfig. The zero value works (no email sent).
	Invites InviteConfig
	// PlatformRolesOwned is AUTH_PLATFORM_ROLES_OWNED: a write of
	// is_superuser answers the moved operation, and the users reads take
	// is_superuser from the auth platform roles in AuthSchema.
	PlatformRolesOwned bool
	// AuthSchema is AUTH_DATABASE_SCHEMA (empty: "auth").
	AuthSchema string
	// OrgReactivator is the client of auth-service's organization reactivate
	// route (AUTH_PROXY_ORG_PROVISIONING). Nil leaves PATCH is_active as it
	// was: public.organizations only, no auth call.
	OrgReactivator orgreactivate.Reactivator
	// OrgProvisioner is the client of auth-service's provisioning routes
	// (AUTH_PROXY_ORG_PROVISIONING). Nil leaves the member, invite and delete
	// routes as they were: go-api writes, no auth call.
	OrgProvisioner authprovision.Provisioner
	// OrgDeletionAuth is AUTH_PROXY_URL set: an auth-service holds organizations, so the organization delete asks it to
	// deprovision even with AUTH_PROXY_ORG_PROVISIONING off. False (no auth-service) deletes as before, with no call.
	OrgDeletionAuth bool
	// OrgDeprovisioner is the delete's auth-service client with AUTH_PROXY_ORG_PROVISIONING off; nil while
	// OrgDeletionAuth is the no_client case. Unused with the switch on (OrgProvisioner deprovisions then).
	OrgDeprovisioner OrgDeprovisioner
	// ACROrgRevoker revokes every acr credential of an organization on disable and delete (ACR_REVOKE_*); nil is
	// "not configured": both proceed with one ERROR line and one count.
	ACROrgRevoker OrgCredentialRevoker
	// OrgSuspender is the client of auth-service's organization suspend route, from the same switch; nil leaves PATCH
	// is_active=false as it was.
	OrgSuspender orgreactivate.Suspender
	// OrgState reads the organization's state in auth-service; set with the two verbs above, nil with them.
	OrgState orgreactivate.StateReader
	// OrgWriter writes the organization row through auth-service while it owns the organization writes
	// (AUTH_ORG_WRITES_OWNED): the admin PATCH's name, description and settings, and the delete reads is_active back
	// instead of writing it. Nil leaves go-api the writer.
	OrgWriter orgreactivate.OrgWriter
	// TierIntents delivers the admin PATCH's tier intents to auth-service, set with OrgWriter (AUTH_ORG_WRITES_OWNED).
	TierIntents TierIntentDelivery
	// Delegator starts and ends the admin impersonation session at auth-service (AUTH_PROXY_IMPERSONATION). Nil leaves
	// go-api the writer of the session.
	Delegator sessionissue.Delegator
	// ServiceAccountKeys is the client of auth-service's service account key routes (AUTH_PROXY_SERVICE_ACCOUNT_KEYS).
	// Nil leaves the key routes mounted, answering 503 config_missing.
	ServiceAccountKeys authprovision.ServiceAccountKeys
	// ServiceAccounts is the client of auth-service's service account lifecycle routes (AUTH_PROXY_SERVICE_ACCOUNT_KEYS).
	// Nil leaves the lifecycle routes unmounted, so their paths answer main's 404.
	ServiceAccounts authprovision.ServiceAccounts
	// UsersAdmin is the client of auth-service's user-admin routes, built while users are owned (AUTH_USERS_OWNED).
	// Owned with no client, the admin users writes answer 503.
	UsersAdmin authprovision.UsersAdmin
}

// Routes is the admin area's route set.
func Routes(deps Deps) []httpapi.Route {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	store := pgStore{Pool: deps.Pool, Now: deps.Now, PlatformRolesOwned: deps.PlatformRolesOwned, AuthSchema: deps.AuthSchema}
	auditWriter := audit.PGWriter{Now: deps.Now}
	cache := newImpersonationCache(deps.Valkey, store, logger)
	if deps.Now != nil {
		cache.now = deps.Now
	}
	httpDoer := revokeDoer(deps.HTTPDoer)
	limits := deps.Limits
	if limits == nil {
		limits = httpapi.NewMemoryCounters(deps.Now)
	}
	write := deps.Write
	if write == nil {
		write = httpapi.WriteError
	}
	area := &handlers{
		store:              store,
		audit:              auditWriter,
		cache:              cache,
		handoffs:           valkeyHandoffs{client: deps.Valkey},
		guard:              deps.Guard,
		logger:             logger,
		clickHouseDSN:      deps.ClickHouseDSN,
		decryptor:          deps.Decryptor,
		pagerDuty:          deps.PagerDuty,
		httpDoer:           httpDoer,
		upstreamDoer:       deps.HTTPDoer,
		modelCache:         newLLMModelListCache(),
		write:              write,
		passwordLimiter:    httpapi.NewKeyedLimiter(limits, passwordLimit),
		inviteLimiter:      httpapi.NewKeyedLimiter(limits, inviteLimit),
		invites:            deps.Invites,
		orgReactivator:     deps.OrgReactivator,
		orgProvision:       deps.OrgProvisioner,
		authTablesReduced:  deps.OrgProvisioner != nil,
		orgDeletionAuth:    deps.OrgDeletionAuth,
		orgDeprovision:     deps.OrgDeprovisioner,
		acrOrgRevoker:      deps.ACROrgRevoker,
		orgSuspender:       deps.OrgSuspender,
		orgState:           deps.OrgState,
		orgWriter:          deps.OrgWriter,
		tierIntents:        deps.TierIntents,
		delegator:          deps.Delegator,
		serviceAccountKeys: deps.ServiceAccountKeys,
		serviceAccounts:    deps.ServiceAccounts,
		usersAdmin:         deps.UsersAdmin,
	}
	if deps.ClickHouse != nil {
		area.spend = clickhouseSpend{conn: deps.ClickHouse}
	}
	return area.routes()
}

// routes is this area's full route set: impersonation, users, orgs.
func (h *handlers) routes() []httpapi.Route {
	var out []httpapi.Route
	out = append(out, h.impersonationRoutes()...)
	out = append(out, h.handoffRoutes()...)
	out = append(out, h.userRoutes()...)
	out = append(out, h.orgRoutes()...)
	out = append(out, h.governanceRoutes()...)
	out = append(out, h.serviceAccountKeyRoutes()...)
	out = append(out, h.serviceAccountRoutes()...)
	return out
}

// handlers holds the built dependencies every admin route handler closes
// over.
type handlers struct {
	store  pgStore
	audit  audit.Writer
	cache  *impersonationCache
	guard  *policy.Guard
	logger *slog.Logger

	// handoffs is the one-use record of each impersonation start handoff.
	handoffs valkeyHandoffs

	// clickHouseDSN, decryptor, pagerDuty and httpDoer are the org-deletion
	// route's own dependencies (CHAOS-6306); every other handler in this
	// package ignores them.
	clickHouseDSN string
	// readGrants replaces the org deletion's grant read in tests; nil reads
	// SHOW GRANTS FOR CURRENT_USER FINAL.
	readGrants func(context.Context, driver.Conn) ([]string, error)
	// readRefreshStates replaces the org deletion's read of system.view_refreshes
	// in tests; nil reads it.
	readRefreshStates func(context.Context, driver.Conn, []string) (uint64, error)
	// spend is the LLM spend route's ClickHouse reader; nil when the api has no
	// ClickHouse login.
	spend     spendReader
	decryptor providerfoundation.FernetDecryptor
	pagerDuty providerfoundation.PagerDutyRevokeConfig
	httpDoer  providerfoundation.HTTPDoer
	// pagerDutySleep replaces the PagerDuty services call's retry wait in tests; nil sleeps on a timer.
	pagerDutySleep func(context.Context, time.Duration) error
	// upstreamDoer is Deps.HTTPDoer as given: nil means the PagerDuty
	// callback and credential-validation calls build their own client with
	// the reference's timeout and redirect policy, which the defaulted
	// httpDoer above would bypass.
	upstreamDoer providerfoundation.HTTPDoer
	modelCache   *llmModelListCache
	// validateURL and storedKey replace the base url validator and the stored key read in tests.
	validateURL func(context.Context, string) (bool, string, error)
	storedKey   func(context.Context, string) (string, error)
	// storedPurposeKey replaces the stored purpose override key read in tests.
	storedPurposeKey func(context.Context, string, llmorgsettings.Purpose) (string, error)
	// storedScopeBaseURL replaces the stored base_url read of one scope ("" = the default row) in tests.
	storedScopeBaseURL func(context.Context, string, llmorgsettings.Purpose) (string, error)
	// write renders this area's own directly-written errors (the keyed
	// rate limiter's 429) in the same wire shape every other error uses.
	write httpapi.ErrorWriter
	// One KeyedLimiter per limited route, all over Deps.Limits: the limits
	// themselves are passwordLimit and inviteLimit.
	passwordLimiter *httpapi.KeyedLimiter
	inviteLimiter   *httpapi.KeyedLimiter
	invites         InviteConfig
	// orgReactivator is Deps.OrgReactivator: when set, a PATCH that turns an
	// inactive organization active reaches auth-service before any write.
	orgReactivator orgreactivate.Reactivator
	// orgProvision is Deps.OrgProvisioner: when set, the member, invite and
	// delete routes ask auth-service and write nothing of their own.
	orgProvision authprovision.Provisioner
	// authTablesReduced is AUTH_PROXY_ORG_PROVISIONING (users are owned): the River step then grants the api role no write on
	// memberships, no INSERT or UPDATE on org_invites and only column UPDATE on organizations (postgres.ReducedOrgAuthPosture),
	// so the org purge takes no row lock on the two child tables and never deletes memberships.
	authTablesReduced bool
	// orgDeletionAuth and orgDeprovision are Deps.OrgDeletionAuth and Deps.OrgDeprovisioner.
	orgDeletionAuth bool
	orgDeprovision  OrgDeprovisioner
	// orgDeletionSource and orgDeletionActor are the source and actor of an org_deletion_records row: empty is the route
	// (its actor is the acting user); the operator verb sets "cli" and the --actor id its deprovision call resolves.
	orgDeletionSource string
	orgDeletionActor  *uuid.UUID
	// acrOrgRevoker is Deps.ACROrgRevoker.
	acrOrgRevoker OrgCredentialRevoker
	// openOrgDeletionClickHouse replaces the org deletion's ClickHouse preflight in tests; nil is the preflight.
	openOrgDeletionClickHouse func(context.Context) (*orgDeletionClickHouse, error)
	// orgSuspender is Deps.OrgSuspender, the PATCH is_active=false counterpart.
	orgSuspender orgreactivate.Suspender
	// orgState is Deps.OrgState: the read whose revision the is_active call sends.
	orgState orgreactivate.StateReader
	// orgWriter is Deps.OrgWriter; non-nil means auth-service owns the organization writes.
	orgWriter orgreactivate.OrgWriter
	// tierIntents is Deps.TierIntents.
	tierIntents TierIntentDelivery
	// delegator is Deps.Delegator; non-nil routes the impersonation start and stop through auth-service.
	delegator sessionissue.Delegator
	// serviceAccountKeys is Deps.ServiceAccountKeys; nil answers the key routes 503 config_missing.
	serviceAccountKeys authprovision.ServiceAccountKeys
	// serviceAccounts is Deps.ServiceAccounts; nil leaves the lifecycle routes unmounted.
	serviceAccounts authprovision.ServiceAccounts
	// usersAdmin is Deps.UsersAdmin: while users are owned, the admin users writes go to auth-service through it.
	usersAdmin authprovision.UsersAdmin
}

// passwordLimit is users.py's `@limiter.limit(ADMIN_PASSWORD_LIMIT =
// "5/hour", key_func=get_admin_user_key)` on set_user_password, and
// inviteLimit orgs.py's `@limiter.limit("10/hour", key_func=
// get_admin_user_key)` on create_org_invite: fixed window per (admin, exact
// path). The IDs are the shared store's namespace; do not rename them once
// deployed (a rename resets every counter).
var (
	passwordLimit = httpapi.Limit{ID: "admin_password", Count: 5, Window: time.Hour}
	inviteLimit   = httpapi.Limit{ID: "admin_org_invite", Count: 10, Window: time.Hour}
)

// revokeDoer is the client of PagerDuty's token revoke, which carries a bearer token in its body: httpx does not
// follow redirects and has a 10s timeout, so neither may this client (http.DefaultClient would replay a 307's body,
// token included, to the redirect target). A supplied client is used as given: the revoke call itself (providerfoundation.RevokePagerDutyOAuthToken) follows no redirect.
func revokeDoer(supplied providerfoundation.HTTPDoer) providerfoundation.HTTPDoer {
	if supplied == nil {
		return httpguard.NewClient(10 * time.Second)
	}
	return supplied
}
