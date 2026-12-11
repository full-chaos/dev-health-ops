// Package apiservice is `dho api`: the Go HTTP api that takes over the
// Python api's REST routes one area at a time.
//
// This package holds the service shell: transport, middleware, and the top-
// level Routes() that composes each area package's own route set. CHAOS-6244
// mounted the first business routes (the acr area, internal/apiservice/acr);
// CHAOS-6246 added the external-ingest area (internal/api/externalingest);
// CHAOS-6247 added the webhook-intake area (internal/api/webhookintake);
// every other path still gets the Python api's own 404 body until its own
// area package adds routes. What runs for every request, business route or
// not, is the transport every route inherits:
//
//   - the shared process runtime (internal/platform/shell): flags > env
//     configuration, the redacting JSON logger, OTEL, and the operator
//     listener with /healthz, /readyz and /metrics on --http-addr;
//   - a SEPARATE api listener on --api-addr, so probes never meet request
//     middleware;
//   - the transport middleware of internal/auth/httpapi (request id, panic
//     recovery, body bound, deadline), rendering every error in the Python
//     api's wire shape (errors.go);
//   - the Python api's security headers and CORS behaviour (headers.go,
//     cors.go), in the Python request order.
//
// Per-route policy (principal, org scope, impersonation, client rate limits,
// origin validation, licensing, audit) arrives with the first route that needs
// it; see the design spec's section 4.
package apiservice

import (
	"context"
	"errors"
	"github.com/full-chaos/dev-health-ops/internal/api/acrcredentials"
	"github.com/full-chaos/dev-health-ops/internal/api/apimetrics"
	"github.com/full-chaos/dev-health-ops/internal/platform/removedenv"
	envsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/synchandoff"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"time"

	"github.com/full-chaos/dev-health-go/authverify"

	"github.com/full-chaos/dev-health-ops/internal/api/billing"
	"github.com/full-chaos/dev-health-ops/internal/api/billing/stripeclient"
	"github.com/full-chaos/dev-health-ops/internal/api/buildinfo"
	"github.com/full-chaos/dev-health-ops/internal/api/credentials"
	"github.com/full-chaos/dev-health-ops/internal/api/externalingest"
	"github.com/full-chaos/dev-health-ops/internal/api/githubapp"
	healthroutes "github.com/full-chaos/dev-health-ops/internal/api/health"
	"github.com/full-chaos/dev-health-ops/internal/api/integrationsadmin"
	"github.com/full-chaos/dev-health-ops/internal/api/orgs"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/producttelemetry"
	"github.com/full-chaos/dev-health-ops/internal/api/pyheaders"
	"github.com/full-chaos/dev-health-ops/internal/api/session"
	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
	"github.com/full-chaos/dev-health-ops/internal/api/sso"
	"github.com/full-chaos/dev-health-ops/internal/api/syncadmin"
	"github.com/full-chaos/dev-health-ops/internal/api/teamsidentity"
	"github.com/full-chaos/dev-health-ops/internal/api/telemetry"
	"github.com/full-chaos/dev-health-ops/internal/api/webhookintake"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/acr"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/customerpush"
	"github.com/full-chaos/dev-health-ops/internal/auth/acraudience"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/auth/pushevent"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/egressguard"
	"github.com/full-chaos/dev-health-ops/internal/llmorgsettings"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
	"github.com/full-chaos/dev-health-ops/internal/platform/shell"
	"github.com/full-chaos/dev-health-ops/internal/platform/usersownedswitch"
	"github.com/full-chaos/dev-health-ops/internal/platform/version"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	schedsync "github.com/full-chaos/dev-health-ops/internal/scheduler/sync"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// requestTimeout bounds every request context. The Python api has no
	// per-request bound; a route that needs a different one declares it when it
	// is ported.
	requestTimeout = 60 * time.Second
	// maxBodyBytes bounds every request body at the ingress in front of both
	// planes (proxy-body-size 50m on the prod ops ingress). The Python api has
	// no bound of its own, so any body the ingress forwards reaches it; this
	// default keeps that true for the Go api.
	maxBodyBytes = 50 << 20
	// maxHeaderBytes is the smallest bound under which the api accepts every
	// request head the Python api accepts. uvicorn on h11 (the last uv.lock), with the
	// head arriving in one piece, accepts a request line of up to 127,917
	// bytes of target and a single header value of up to 127,887 bytes;
	// net/http reads MaxHeaderBytes plus its own slop (measured +4,040 bytes
	// for a long target, +4,019 for a long header). The raw-HTTP golden pins
	// the edges.
	maxHeaderBytes = 123877
	// maxHeaderValueCount is high enough that the byte bound, not a count,
	// ends a request head, as in uvicorn, which has no count limit: the
	// shortest header line is 4 bytes, so 32,768 lines cannot fit the bound.
	maxHeaderValueCount = 32 << 10
	// idleTimeout is uvicorn's timeout_keep_alive default (5 s), which the
	// Python api runs with: a client reusing a connection idle longer than
	// that finds it closed on either plane.
	idleTimeout = 5 * time.Second
	// listenerCheck is the readiness check that fails until the api listener
	// is bound.
	listenerCheck = "api_listener"
	// apiDatabaseCheck is the readiness check that fails until the api role's
	// (CHAOS-6269, devhealth_api) Postgres pool is reachable AND holds exactly
	// its declared apiPosture() privilege manifest -- see
	// postgres.CheckAPIAuthorization's doc comment. It is registered only
	// when APIDatabaseURI is configured (buildDeps, deps.go).
	apiDatabaseCheck = "api_database"
	// apiValkeyCheck is the readiness check that fails until the Valkey
	// client (the external-ingest area's stream producer, and
	// webhookintake's PagerDuty replay-claim/stream-write path) can PING.
	// It is registered only when ValkeyURI is configured (buildDeps, deps.go).
	apiValkeyCheck = "api_valkey"
	// apiClickHouseCheck is the readiness check that fails until the
	// ClickHouse connection (internal/api/teamsidentity, CHAOS-6251, the
	// first Go api ClickHouse writer) can PING. It is registered only when
	// CLICKHOUSE_URI is configured (buildDeps, deps.go).
	apiClickHouseCheck = "api_clickhouse"
)

// Spec is the shell specification of `dho api`. Exported so a test can run
// the real service through shell.Execute.
var Spec = shell.Spec{
	Service:                         config.APIServiceName,
	Invocation:                      "dho api",
	TraceServiceName:                config.APIServiceName,
	ConfigureDependenciesWithLogger: configureChecked,
}

// Command is the `api` vertical of the dho binary.
func Command() cli.Command {
	return cli.Command{
		Name:    "api",
		Summary: "serve the Go HTTP api",
		Kind:    cli.Service,
		// dev-hops's root --log-level, typed before the command, is this service's own flag.
		RootFlags: []cli.RootFlag{cli.RootLogLevel},
		Run: func(ctx context.Context, env cli.Env) int {
			return shell.Execute(ctx, Spec, env.Args, env.Lookup, shell.IO{
				Stdout: env.Stdout,
				Stderr: env.Stderr,
			})
		},
	}
}

// credentialProbeClient and credentialHostLookup are the credential
// connection test's outbound seams: nil in production (a client that follows
// no redirects, the system resolver); the venue oracle replaces them to reach
// a stub provider through the same SSRF guard.
var (
	credentialProbeClient *http.Client
	credentialHostLookup  func(context.Context, string) ([]netip.Addr, error)
)

// Routes is the route set the api mounts, built from deps (the shared
// Postgres pool and Valkey client every area package is handed rather than
// opening its own). deps.Pool is nil when APIDatabaseURI is not configured.
// The /api/v1/internal/* routes are never here; see InternalRoutes.
// webhookintake's routes register unconditionally too: a handler that
// needs a live Pool/Valkey/Producer/Decryptor answers 500 at request time
// (its own Deps doc comment). Each area package contributes its own
// []httpapi.Route; this function only concatenates them.
func Routes(deps Deps, logger *slog.Logger) []httpapi.Route {
	limits, err := limitStore(deps)
	if err != nil {
		// Only a nil Valkey client can fail it and that path is not taken; keep
		// the process up on the in-process store rather than mount no limits.
		logger.Error("api: shared rate limiter unavailable; using the in-process limiter", "error", err)
		limits = httpapi.NewMemoryCounters(deps.Now)
	}
	var routes []httpapi.Route
	routes = append(routes, externalingest.Routes(externalingest.Deps{
		Cipher:   deps.Decryptor,
		Pool:     deps.Pool,
		Valkey:   deps.Valkey,
		Logger:   logger,
		Counters: limits,
	})...)
	routes = append(routes, healthroutes.Routes(healthroutes.Deps{
		// deps.ClickHouse is the api's own dedicated ClickHouse login
		// (CHAOS-6310), the SAME connection internal/api/teamsidentity's
		// routes use -- one process, one ClickHouse credential (R395),
		// never a fresh connection from a separate, generic DSN a real
		// deployment's api Secret has no reason to also carry.
		Pool: deps.Pool, ClickHouse: deps.ClickHouse, ValkeyURI: deps.Probes.ValkeyURI,
		ExpectedWorkerGroups: deps.Probes.ExpectedWorkerGroups, Logger: logger,
		RateLimiterBackend: limits.Backend(),
	})...)
	routes = append(routes, producttelemetry.Routes(&producttelemetry.ValkeyStreams{URI: deps.Telemetry.ValkeyURI}, logger)...)
	routes = append(routes, buildinfo.Routes(deps.Guard, version.Current("api"))...)
	// The /api/v1/auth/* proxy to auth-service (CHAOS-10231): each flag off
	// keeps go-api's own handler; on, only the innermost handler forwards,
	// behind go-api's guard, validator and rate limiter.
	proxy := newAuthProxy(deps.AuthProxy, logger).withImpersonatingCallerRefusal(deps.Guard)
	routes = append(routes, session.Routes(session.Deps{
		Pool: deps.Pool, Guard: deps.Guard, Auth: deps.Auth,
		// The api's own ClickHouse login: organization activity.
		ClickHouse: deps.ClickHouse, Limits: limits, Write: WriteError, OAuth: deps.SessionOAuth, Logger: logger,
		Mail: deps.Invites, RegisterLimit: deps.RegisterLimit, Inner: proxy.inner, Issuer: deps.SessionIssuer,
		PlatformRoles: deps.platformRoles(),
		Provision:     deps.OrgProvisioner, OrgWriter: deps.OrgWriter,
	})...)
	// Outside the guard block: with no guard, oauthRoutes logs its ERROR line instead of the pair being silently absent.
	routes = append(routes, proxy.oauthRoutes(limits)...)
	if deps.Guard != nil {
		routes = append(routes, orgs.Routes(deps.Pool, deps.Guard, logger, deps.OrgWriter)...)
		routes = append(routes, telemetry.Routes(deps.Pool, deps.Guard, deps.Auth, deps.Telemetry.Endpoint, logger)...)
		routes = append(routes, customerpush.Routes(customerpush.Deps{Pool: deps.Pool, Guard: deps.Guard, Logger: logger, Cipher: deps.Decryptor,
			PushLifecycleEvents: deps.PushLifecycleEvents, AuthSchema: deps.AuthSchema})...)
		routes = append(routes, syncadmin.Routes(syncadmin.Deps{Pool: deps.Pool, ClickHouse: deps.ClickHouse, Guard: deps.Guard, Logger: logger, Decryptor: deps.Decryptor, Now: deps.Now, JiraHTTP: deps.SyncJiraHTTP})...)
		routes = append(routes, credentials.Routes(credentials.Deps{Pool: deps.Pool, Guard: deps.Guard, Cipher: deps.Decryptor, Logger: logger, Now: deps.Now,
			HTTPClient: credentialProbeClient, HostLookup: credentialHostLookup})...)
		routes = append(routes, githubapp.Routes(githubapp.Deps{Pool: deps.Pool, Guard: deps.Guard, Valkey: deps.Valkey, Cipher: deps.Decryptor,
			Logger: logger, Now: deps.Now, Config: deps.GitHubApp, Signer: deps.GitHubStateSigner,
			HTTPClient: deps.GitHubAppHTTPClient, GitHubURL: deps.GitHubAppURL, GitHubAPIURL: deps.GitHubAppAPIURL})...)
		routes = append(routes, integrationsadmin.Routes(integrationsadmin.Deps{Pool: deps.Pool, Guard: deps.Guard, Logger: logger, Now: deps.Now,
			Discovery: integrationDiscovery(deps, logger), HandoffWait: deps.IntegrationHandoffWait})...)
		if deps.ClickHouse != nil {
			routes = append(routes, teamsidentity.Routes(deps.ClickHouse, deps.Guard, logger, deps.Pool, deps.Decryptor)...)
		}
	}
	// admin is this Service's other consumer of policy.Guard: mounted only
	// when the protected-route runtime is actually up (deps.Pool
	// configured); with no pool these paths are simply absent from the mux,
	// same as any other not-yet-ported area.
	if deps.Pool != nil && deps.Guard != nil {
		routes = append(routes, sso.Routes(sso.Deps{
			Pool: deps.Pool, Guard: deps.Guard, Logger: logger, Now: deps.Now, Write: WriteError,
			// The two OIDC routes' provider-secret decrypt, AEAD state
			// key and login token pair (CHAOS-6658); every other SSO
			// route still ignores these three fields (sso.go's own doc
			// comment). Cipher is the same FernetDecryptor
			// (SETTINGS_ENCRYPTION_KEY) every other stored-secret decrypt
			// in this process already uses. StateSecret is
			// SSO_STATE_SECRET only (statePurposeSecrets);
			// HKDF derives one key per protocol from it (state.go).
			Cipher: deps.Decryptor, StateSecret: deps.SSOStateSecret, Inner: proxy.inner,
			Issuer: deps.SessionIssuer, PlatformRoles: deps.platformRoles(), Providers: deps.SSOProviders, Domains: deps.SSODomains, OrgEntitled: deps.SSOOrgEntitled,
		})...)
		billing.LogUnconfigured(logger, deps.StripeWebhookSecret, deps.StripeSecretKey)
		routes = append(routes, billing.Routes(billing.Deps{
			Pool: deps.Pool, Guard: deps.Guard, Stripe: deps.Stripe, Config: deps.BillingConfig, Logger: logger,
			WebhookSecret: deps.StripeWebhookSecret, LicensePrivateKey: deps.LicensePrivateKey, StripeKey: deps.StripeSecretKey, Producer: deps.Producer, TierIntents: deps.TierIntents,
			// Threaded through like every other area's Now above (deps.Now nil
			// in production defaults to time.Now, both here and inside
			// billing.Deps itself); CHAOS-7032's frozen webhook goldens are the
			// first caller that actually injects a fixed clock, so the Stripe
			// signature timestamp check judges a replay at the instant it was
			// recorded for, not the instant it happens to replay at.
			Now: deps.Now, PlatformRoles: deps.platformRoles(),
		})...)
		routes = append(routes, acrcredentials.Routes(acrcredentials.Deps{Guard: deps.Guard, Revoker: deps.ACRRevoker, Logger: logger,
			Members: policy.PGStore{Pool: deps.Pool, AuthSchema: deps.AuthSchema, PlatformRolesOwned: deps.PlatformRolesOwned}})...)
		routes = append(routes, admin.Routes(admin.Deps{
			Pool:               deps.Pool,
			Valkey:             deps.Valkey,
			Guard:              deps.Guard,
			Logger:             logger,
			ClickHouseDSN:      deps.ClickHouseDSN,
			ClickHouse:         deps.ClickHouse,
			Decryptor:          deps.Decryptor,
			PagerDuty:          deps.PagerDuty,
			HTTPDoer:           deps.HTTPDoer,
			Now:                deps.Now,
			Write:              WriteError,
			Limits:             limits,
			Invites:            deps.Invites,
			PlatformRolesOwned: deps.PlatformRolesOwned,
			AuthSchema:         deps.AuthSchema,
			OrgReactivator:     deps.OrgReactivator,
			OrgProvisioner:     deps.OrgProvisioner,
			OrgDeletionAuth:    deps.OrgDeletionAuth,
			OrgDeprovisioner:   deps.OrgDeprovisioner, ACROrgRevoker: deps.ACROrgRevoker,
			OrgSuspender: deps.OrgSuspender,
			OrgState:     deps.OrgState, OrgWriter: deps.OrgWriter, TierIntents: deps.TierIntents,
			Delegator:          deps.Delegator,
			ServiceAccountKeys: deps.ServiceAccountKeys,
			ServiceAccounts:    deps.ServiceAccounts,
			UsersAdmin:         deps.UsersAdmin,
		})...)
	}
	webhookintake.LogUnconfiguredSecrets(logger)
	routes = append(routes, webhookintake.Routes(webhookintake.Deps{
		Pool:      deps.Pool,
		Valkey:    deps.Valkey,
		Producer:  deps.Producer,
		Decryptor: deps.Decryptor,
		Logger:    logger,
		Counters:  limits,
	})...)
	proxy.seedSeries(routes)
	return markResponseModels(proxy.wrap(routes))
}

// configureChecked is the production entry: it stops startup on an empty
// JWT_ISSUER or JWT_AUDIENCE, then runs configure. The config layer keeps a
// present empty value (as the Python api does), but neither the access-token
// verifier nor the GitHub install-state signer can run with an empty claim
// (jwt.WithIssuer("") switches the check off). It runs whether or not a
// database is configured, so the mistake is not hidden until one is. A
// production Config always carries a non-empty default; tests that call
// configure directly with a bare Config do not pass through this check.
func configureChecked(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
) ([]lifecycle.Component, error) {
	egressguard.LoadAllowList()
	// The shell logs only the reason code of a dependency error, so the key
	// name travels in the dependencyFailure log line.
	if cfg.APIJWTIssuer == "" {
		return nil, dependencyFailure(ctx, logger, "api_jwt_claims", "api_jwt_issuer_empty",
			errors.New("JWT_ISSUER is set but empty: unset it to use the default, or give it a value"))
	}
	if cfg.APIJWTAudience == "" {
		return nil, dependencyFailure(ctx, logger, "api_jwt_claims", "api_jwt_audience_empty",
			errors.New("JWT_AUDIENCE is set but empty: unset it to use the default, or give it a value"))
	}
	return configure(ctx, cfg, registry, logger)
}

func configure(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
) ([]lifecycle.Component, error) {
	return configureWith(ctx, cfg, registry, logger, nil)
}

// orgStateReconciler is the is_active reconcile loop: only with the organization client, so only with
// AUTH_PROXY_ORG_PROVISIONING on, and only with a database.
func orgStateReconciler(deps Deps, logger *slog.Logger) []lifecycle.Component {
	if deps.OrgState == nil || deps.Pool == nil {
		return nil
	}
	return []lifecycle.Component{admin.NewOrgStateReconciler(deps.Pool, deps.OrgState, logger).WithWritesOwned(deps.OrgWriter != nil)}
}

// orgDeletionPreflightTimeout bounds the start-time ClickHouse preflight (Open
// dials and pings; the grant read and discovery are two small queries).
const orgDeletionPreflightTimeout = 15 * time.Second

// logOrgDeletionPreflight logs, once at start and without failing it, whether
// the org deletion could purge ClickHouse: orgdelete_clickhouse_preflight=ok, or
// =refused with the named reason. Never the DSN, the login or an error text.
func logOrgDeletionPreflight(ctx context.Context, logger *slog.Logger, dsn string) {
	ctx, cancel := context.WithTimeout(ctx, orgDeletionPreflightTimeout)
	defer cancel()
	if reason := admin.OrgDeletionPreflight(ctx, dsn); reason != "" {
		logger.WarnContext(ctx, "orgdelete_clickhouse_preflight", slog.String("orgdelete_clickhouse_preflight", "refused"), slog.String("reason", reason))
		return
	}
	logger.InfoContext(ctx, "orgdelete_clickhouse_preflight", slog.String("orgdelete_clickhouse_preflight", "ok"))
}

// RegisterOperatorMetrics puts the api's counters on the operator
// /metrics, the Go api's scrape surface (the Python api served its
// prometheus_client counters on /metrics): the OTel instruments, each
// declared under the Python counter name, as one fragment.
func RegisterOperatorMetrics(registry *health.Registry, deps *Deps) error {
	if err := apimetrics.Register(registry); err != nil {
		return err
	}
	// CHAOS-8816: what PATCH /sync-configs/{id} does to dataset rows (rows
	// switched on or off). It replaces the
	// dataset-drift repair counter: a save no longer rewrites rows its own
	// change does not name.
	if err := registry.RegisterMetrics("sync_config_dataset_selection", syncadmin.SelectionMetricsSource()); err != nil {
		return err
	}
	// CHAOS-10104: the triggers synchandoff.Mint refuses before any write.
	if err := registry.RegisterMetrics("sync_manual_trigger_refused", synchandoff.RefusalMetricsSource()); err != nil {
		return err
	}
	// CHAOS-8222: the manual-trigger await outcome counter and latency histogram
	// (Python's sync_manual_trigger_await_*), counted inside synchandoff.Wait.
	return registry.RegisterMetrics("sync_manual_trigger_await", synchandoff.AwaitMetricsSource())
}

// configureWith is configure with adjust applied to the built Deps before
// the routes are composed. Only a test passes adjust (to point a client at
// a fake external service); production always runs configure.
func configureWith(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
	adjust func(*Deps),
) ([]lifecycle.Component, error) {
	removedenv.ObserveOrgsOwned(ctx, envsecrets.ProcessLookup, logger)
	usersownedswitch.Observe(ctx, envsecrets.ProcessLookup, logger)
	warnRetiredJWTSecretKey(ctx, envsecrets.ProcessLookup, logger)
	warnSharedStateSecret(ctx, cfg, logger)
	if err := checkTrustedProxies(logger); err != nil {
		return nil, dependencyFailure(ctx, logger, "api_trusted_proxies", "api_trusted_proxies_invalid", err)
	}
	authProxy, err := ParseAuthProxyConfig(envsecrets.ProcessLookup)
	authProxy.WarnInvalidSwitches(ctx, logger)
	if err != nil {
		var onlyShadow bool
		if authProxy, onlyShadow = shadowOnlyProxyFault(envsecrets.ProcessLookup); !onlyShadow {
			return nil, dependencyFailure(ctx, logger, "api_auth_proxy", "api_auth_proxy_config_invalid", err)
		}
	}
	acrProjectScope, err := ParseACRAccessProjectScope(envsecrets.ProcessLookup)
	if err != nil {
		return nil, dependencyFailure(ctx, logger, "api_acr_project_scope", "api_acr_project_scope_config_invalid", err)
	}
	deps, depComponents, err := buildDeps(ctx, cfg, registry, logger, authProxy, acrProjectScope)
	if err != nil {
		return nil, err
	}
	deps.ACRRevoker, deps.ACROrgRevoker = acrRevokers(envsecrets.ProcessLookup, logger)
	if err := ParseUsersOwned(authProxy); err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_users_owned", "api_users_owned_config_invalid", err)
	}
	deps.SSOProvidersOwned = ParseSSOProvidersOwned(envsecrets.ProcessLookup, authProxy, logger)
	ssoDomainProofs := ParseSSODomainProofs(envsecrets.ProcessLookup, authProxy, logger)
	var platformRolesValid bool
	if deps.PlatformRolesOwned, platformRolesValid = rule.OwnedFromLookup(envsecrets.ProcessLookup); !platformRolesValid {
		ownedswitch.Warn(envsecrets.ProcessLookup, logger, true, rule.OwnedEnv, deps.PlatformRolesOwned)
	}
	deps.PushLifecycleEvents, err = pushevent.ParsePushLifecycleEvents(envsecrets.ProcessLookup)
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_push_lifecycle_events", "api_push_lifecycle_events_config_invalid", err)
	}
	provisioningCred, sessionCred, err := newCredentials(authProxy, envsecrets.ProcessLookup)
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_workload_credential", "api_workload_credential_config_invalid", err)
	}
	deps.SessionIssuer, err = sessionIssuer(authProxy, sessionCred)
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_session_issue", "api_session_issue_config_invalid", err)
	}
	deps.Delegator = impersonationDelegator(ctx, authProxy, deps.SessionIssuer, logger)
	orgClient, err := orgLifecycleClient(authProxy, provisioningCred)
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_org_provisioning", "api_org_provisioning_config_invalid", err)
	}
	if deps.OrgWriter = orgWriter(ctx, authProxy, orgClient, logger); orgClient != nil {
		deps.OrgReactivator, deps.OrgSuspender, deps.OrgState = orgClient, orgClient, orgClient
	}
	depComponents = append(append(depComponents, orgStateReconciler(deps, logger)...), tierIntentDelivery(&deps, orgClient, logger)...)
	deps.OrgProvisioner, err = orgProvisioner(authProxy, provisioningCred)
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_org_provisioning", "api_org_provisioning_config_invalid", err)
	}
	deps.OrgDeletionAuth, deps.OrgDeprovisioner = orgDeletionDeprovisioner(ctx, logger, authProxy, deps.OrgProvisioner,
		provisioningCred, sessionCred, envsecrets.ProcessLookup)
	deps.ServiceAccountKeys, err = serviceAccountKeys(authProxy, provisioningCred)
	if err == nil {
		deps.ServiceAccounts, err = serviceAccounts(authProxy, provisioningCred)
	}
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_service_account_keys", "api_service_account_keys_config_invalid", err)
	}
	var scope []func(http.Handler) http.Handler
	if deps.Pool != nil {
		protected, err := newProtection(cfg, deps.Pool, deps.PlatformRolesOwned, authProxy, logger)
		if err != nil {
			closeComponents(depComponents)
			return nil, dependencyFailure(ctx, logger, "api_access_token_verifier", "api_protection_config_failed", err)
		}
		deps.Auth, deps.Guard, deps.AuthSchema = protected.auth, protected.guard, protected.authSchema
		decisionPoint := newDecisionPoint(authProxy, envsecrets.ProcessLookup, sharedWorkloadClient(provisioningCred, sessionCred))
		enforcer, err := buildEnforcer(envsecrets.ProcessLookup, logger, decisionPoint)
		if err != nil {
			closeComponents(depComponents)
			return nil, dependencyFailure(ctx, logger, "api_authz_enforce", "api_authz_enforce_config_invalid", err)
		}
		protected.guard.SetEnforcer(enforcer)
		protected.guard.SetShadow(newShadow(decisionPoint, envsecrets.ProcessLookup, logger))
		// ReadOnce first: the org scope and the route's guard read the token
		// org's membership once per request.
		scope = []func(http.Handler) http.Handler{protected.auth.ReadOnce, protected.scope.Principal, protected.scope.OrgScope, protected.scope.Impersonation}
	}
	var accessKeys authverify.KeySource
	deps.AccessVerify, accessKeys, err = buildAccessVerify(envsecrets.ProcessLookup, deps.Auth, logger)
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_access_verify", "api_access_verify_config_invalid", err)
	}
	deps.SSOProviders = ssoProvidersClient(authProxy, deps.SSOProvidersOwned, sharedWorkloadClient(provisioningCred, sessionCred), logger)
	deps.SSODomains = ssoDomainsClient(authProxy, ssoDomainProofs, sharedWorkloadClient(provisioningCred, sessionCred), logger)
	deps.UsersAdmin, err = usersAdminClient(authProxy, sharedWorkloadClient(provisioningCred, sessionCred))
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_users_admin", "api_users_admin_config_invalid", err)
	}
	deps.ACRWorkload, err = buildACRWorkload(envsecrets.ProcessLookup, accessKeys, acrSubjectSourceOf(deps.Pool, deps.AuthSchema))
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_acr_workload", "api_acr_workload_config_invalid", err)
	}
	if deps.AccessVerify != nil && deps.Auth != nil {
		if err := deps.Auth.RouteAccess(routedAccessVerify{deps.AccessVerify}, goAPIAccessService); err != nil {
			closeComponents(depComponents)
			return nil, dependencyFailure(ctx, logger, "api_access_verify", "api_access_verify_config_invalid", err)
		}
	}
	if err := RegisterOperatorMetrics(registry, &deps); err != nil {
		closeComponents(depComponents)
		return nil, err
	}
	deps.Probes = ProbeConfig{
		ValkeyURI:            cfg.ValkeyURI.Reveal(),
		ExpectedWorkerGroups: cfg.APIExpectedWorkerGroups,
	}
	deps.Telemetry = TelemetryConfig{Endpoint: cfg.TelemetryEndpoint, ValkeyURI: cfg.ValkeyURI.Reveal()}
	// deps.Decryptor is already set by buildDeps (webhookintake's own
	// SettingsEncryptionKey gating) when a pool is configured -- the only
	// case admin.Routes (and its org-deletion PagerDuty revoke call) is
	// ever mounted at all. PagerDuty is the org-deletion route's own
	// dependency (CHAOS-6306): the OAuth client config used to revoke a
	// stored token.
	deps.Stripe = stripeclient.New(stripeclient.Options{Key: cfg.StripeSecretKey.Reveal()})
	deps.BillingConfig = cfg.APIBilling
	deps.StripeWebhookSecret = cfg.StripeWebhookSecret
	deps.StripeSecretKey = cfg.StripeSecretKey
	deps.LicensePrivateKey = cfg.LicensePrivateKey
	deps.PagerDuty = providerfoundation.PagerDutyRevokeConfig{ClientID: cfg.PagerDutyOAuthClientID.Reveal(), ClientSecret: cfg.PagerDutyOAuthSecret.Reveal(), RedirectURI: cfg.PagerDutyOAuthRedirectURI}
	// deps.ClickHouseDSN: see Deps' own doc comment for why this is
	// CLICKHOUSE_URI, never API_CLICKHOUSE_URI.
	if cfg.ClickHouseURI.Configured() {
		deps.ClickHouseDSN = cfg.ClickHouseURI.Reveal()
	}
	deps.Invites = inviteConfig(cfg, logger, envsecrets.ProcessLookup)
	deps.GitHubApp = GitHubAppConfig(envsecrets.ProcessLookup)
	deps.SSOStateSecret, deps.GitHubStateSigner = statePurposeSecrets(cfg)
	if deps.SSOStateSecret == "" {
		logger.Warn("config_missing: SSO_STATE_SECRET is not set; the OIDC, SAML and OAuth sign-in routes answer 503")
	}
	if deps.GitHubStateSigner.Secret == "" {
		logger.Warn("config_missing: GITHUB_APP_STATE_SECRET is not set; the GitHub App install routes answer 503")
	}
	deps.RegisterLimit, err = registerLimit(envsecrets.ProcessLookup)
	if err != nil {
		closeComponents(depComponents)
		return nil, dependencyFailure(ctx, logger, "api_server", "api_register_limit_invalid", err)
	}
	logAuthProxyRouting(ctx, logger, deps.AuthProxy)
	if adjust != nil {
		adjust(&deps)
	}
	logOrgDeletionPreflight(ctx, logger, deps.ClickHouseDSN)
	gate := NewIntakeGate(&deps, logger)
	server, err := newServer(cfg, logger, Routes(deps, logger), gate, deps.AuthProxy.ScopeExemptRoutes(), scope...)
	if err != nil {
		return nil, dependencyFailure(ctx, logger, "api_server", "api_server_config_failed", err)
	}
	// The billing-edge listener (CHAOS-6520): opt-in, its own address.
	if cfg.APIBillingEdgeAddress != "" {
		billing.LogUnconfigured(logger, deps.StripeWebhookSecret, deps.StripeSecretKey)
		edge, err := NewEdgeServer(cfg, logger, billing.EdgeRoutes(billing.Deps{
			Pool: deps.Pool, Stripe: deps.Stripe, Config: deps.BillingConfig, Logger: logger.With(slog.String("listener", "billing-edge")),
			WebhookSecret: deps.StripeWebhookSecret, LicensePrivateKey: deps.LicensePrivateKey, StripeKey: deps.StripeSecretKey, Producer: deps.Producer,
			PlatformRoles: deps.platformRoles(), TierIntents: deps.TierIntents,
		}))
		if err != nil {
			return nil, dependencyFailure(ctx, logger, "api_server", "api_billing_edge_server_config_failed", err)
		}
		if err := registry.RegisterRequired("billing_edge_listener", func(context.Context) error {
			if edge.Address() == "" {
				return errors.New("billing-edge listener is not bound")
			}
			return nil
		}); err != nil {
			return nil, dependencyFailure(ctx, logger, "api_server", "api_billing_edge_listener_check_register_failed", err)
		}
		depComponents = append(depComponents, edge)
	}
	// The internal listener (CHAOS-7181): opt-in, its own address.
	if cfg.APIInternalAddress != "" {
		internal, err := NewInternalServer(cfg, logger, InternalRoutes(deps, logger.With(slog.String("listener", "internal"))))
		if err != nil {
			return nil, dependencyFailure(ctx, logger, "api_server", "api_internal_server_config_failed", err)
		}
		if err := registry.RegisterRequired("internal_listener", func(context.Context) error {
			if internal.Address() == "" {
				return errors.New("internal listener is not bound")
			}
			return nil
		}); err != nil {
			return nil, dependencyFailure(ctx, logger, "api_server", "api_internal_listener_check_register_failed", err)
		}
		depComponents = append(depComponents, internal)
	}
	// The rate-limit store error counter is scraped from the operator
	// /metrics: the api installs no OTel meter provider, so this is the one
	// place it is observable.
	if err := registry.RegisterMetrics("api_rate_limit_store", httpapi.RateLimitStoreErrors); err != nil {
		return nil, dependencyFailure(ctx, logger, "api_server", "api_metrics_register_failed", err)
	}
	if err := registry.RegisterRequired(listenerCheck, func(context.Context) error {
		if server.Address() == "" {
			return errors.New("api listener is not bound")
		}
		return nil
	}); err != nil {
		return nil, dependencyFailure(ctx, logger, "api_server", "api_listener_check_register_failed", err)
	}
	return append(depComponents, server), nil
}

// InternalRoutes is the internal listener's route set (CHAOS-7181): the
// /api/v1/internal/* routes. They are NOT part of Routes, so the public
// listener has no handler for them; only the listener bound to
// APIInternalAddress serves them. The network boundary (the chart's
// NetworkPolicy, no Ingress) is the first control; every route also checks
// the acr-api workload token, the only bearer it accepts.
func InternalRoutes(deps Deps, logger *slog.Logger) []httpapi.Route {
	var store acr.EntitlementStore
	var llmConfig acr.LLMConfigSource
	var auth acr.CredentialStore
	var access acr.PrincipalAccessStore
	if deps.Pool != nil {
		store = acr.PostgresEntitlementStore{Pool: deps.Pool}
		llmConfig = llmorgsettings.Store{Pool: deps.Pool, Decryptor: deps.Decryptor}.ForPurpose(llmorgsettings.PurposeInvestigate)
		auth = acr.PostgresCredentialStore{Pool: deps.Pool, Now: deps.Now}
		// The users, membership and impersonation reads run on go-api's pool
		// (policy.PGStore with the auth schema, as the authenticator reads it).
		// The session a sid names and the user's read listing are
		// auth-service's to answer, read on the client and workload token of
		// go-api's session issue route. Without that client (go-api owns
		// sessions, or no auth-service URL or credential) every read answers
		// 503; start-up does not fail (D6465). Without a ClickHouse connection
		// the empty-org probe fails, so the read answers 503, never a partial
		// answer.
		var sessions acr.SessionStates
		if states, ok := deps.SessionIssuer.(sessionissue.StateReader); ok {
			sessions = states
		}
		var listing acr.ReadableListing
		if reader, ok := deps.SessionIssuer.(sessionissue.ReadableReader); ok {
			listing = reader
		}
		store := acr.NewPostgresAccessStore(deps.Pool,
			policy.PGStore{Pool: deps.Pool, AuthSchema: deps.AuthSchema, PlatformRolesOwned: deps.PlatformRolesOwned},
			listing, acr.ClickHouseRepositoryExistence{Conn: deps.ClickHouse}, sessions)
		// project_scope (CHAOS-12224) only with ACR_ACCESS_PROJECT_SCOPE on: an
		// acr that does not know the field refuses every answer that carries it.
		if deps.ACRAccessProjectScope {
			store.Projects = acr.ClickHouseProjectInventory{Conn: deps.ClickHouse}
			logger.Info("acr principal access: project_scope on", "env", EnvACRAccessProjectScope)
		}
		access = store
	}
	counters, err := limitStore(deps)
	if err != nil {
		logger.Error("api: shared rate limiter unavailable; using the in-process limiter", "error", err)
		counters = httpapi.NewMemoryCounters(deps.Now)
	}
	return internalRoutesWith(acr.Deps{
		Store: store, Logger: logger, LLMConfig: llmConfig,
		Auth: auth, Limiter: httpapi.NewKeyedLimiter(counters, acr.AuthAttemptLimit),
		Workload: deps.ACRWorkload,
		Access:   access, AccessLimiter: httpapi.NewKeyedLimiter(counters, acr.AccessAttemptLimit),
	})
}

// internalRoutesWith builds the acr routes and marks them with the
// response-model table (markResponseModels) here, at the one place they are
// built, so the internal listener serves them as response_model routes: an
// unmarked route makes policy.WriteModel log a false wrong-writer violation on
// every successful response.
func internalRoutesWith(deps acr.Deps) []httpapi.Route {
	return markResponseModels(acr.Routes(deps))
}

// NewInternalServer is the internal listener: the same transport bounds and
// error shapes as the main listener, none of its origin check, CORS or scope
// middleware (an intranet caller sends no Origin or org scope).
func NewInternalServer(cfg config.Config, logger *slog.Logger, routes []httpapi.Route) (*httpapi.Server, error) {
	return httpapi.NewServer(httpapi.ServerOptions{
		Name:                "internal-http",
		Listener:            "internal",
		TrustRemoteSampling: true,
		Address:             cfg.APIInternalAddress,
		Logger:              logger,
		Routes:              routes,
		RequestTimeout:      requestTimeout,
		MaxBodyBytes:        maxBodyBytes,
		ErrorWriter:         WriteError,
		StrictPaths:         true,
		MaxHeaderBytes:      maxHeaderBytes,
		MaxHeaderValueCount: maxHeaderValueCount,
		IdleTimeout:         idleTimeout,
		ExplicitHead:        true,
		ForwardedAllowIPs:   forwardedAllowIPs(),
		Middleware:          []func(http.Handler) http.Handler{buildinfo.Stamp(version.Current("api")), pyheaders.UnhandledErrorShape, CloseHTTP10, DecodedPathRouting},
	})
}

// protection is the protected-route runtime built over the api pool.
type protection struct {
	auth  *policy.Authenticator
	scope *policy.Scope
	guard *policy.Guard
	// authSchema is AUTH_DATABASE_SCHEMA, as the users store reads it.
	authSchema string
}

// retiredJWTSecretKey is the retired HS256 access-token key: go-api reads it no more.
const retiredJWTSecretKey = "JWT_SECRET_KEY"

// warnRetiredJWTSecretKey logs one WARN when JWT_SECRET_KEY is still set. A
// leftover value is config hygiene, never a refused start (D6465).
func warnRetiredJWTSecretKey(ctx context.Context, lookup func(string) (string, bool), logger *slog.Logger) {
	if value, _ := lookup(retiredJWTSecretKey); value != "" {
		logger.WarnContext(ctx, retiredJWTSecretKey+" is set but unused (HS256 retired)")
	}
}

// warnSharedStateSecret logs one WARN when SSO_STATE_SECRET equals GITHUB_APP_STATE_SECRET. One key per
// purpose is config hygiene, never a refused start (product rule 3); the line names the keys, never a value.
func warnSharedStateSecret(ctx context.Context, cfg config.Config, logger *slog.Logger) {
	if cfg.SSOStateSecret.Configured() && cfg.GitHubAppStateSecret.Configured() &&
		cfg.SSOStateSecret.Reveal() == cfg.GitHubAppStateSecret.Reveal() {
		logger.WarnContext(ctx, "SSO_STATE_SECRET equals GITHUB_APP_STATE_SECRET: set one key per purpose")
	}
}

// newProtection builds the principal service. Access tokens are verified by
// the endpoint-profile row only (buildAccessVerify); go-api holds no token key.
// JWT_AUDIENCE still names go-api's audience, never an ACR one (ACP-ADR-13).
func newProtection(cfg config.Config, pool *pgxpool.Pool, platformRolesOwned bool, proxy AuthProxyConfig, logger *slog.Logger) (protection, error) {
	if err := acraudience.Refuse("api", cfg.APIJWTAudience); err != nil {
		return protection{}, err
	}
	authSchema, err := policy.AuthSchemaFromEnv(envsecrets.ProcessGetenv)
	if err != nil {
		return protection{}, err
	}
	auth, err := policy.NewAuthenticator(policy.PGStore{Pool: pool, AuthSchema: authSchema, PlatformRolesOwned: platformRolesOwned}, logger)
	if err != nil {
		return protection{}, err
	}
	delegated, err := goAPIDelegatedRows()
	if err != nil {
		return protection{}, err
	}
	auth.DelegatedRows(delegated)
	rows, err := goAPIScopeRows()
	if err != nil {
		return protection{}, err
	}
	scope := policy.NewScope(auth, logger)
	scope.DeclaredRows(rows)
	// With impersonation through auth-service, the delegated bearer is the
	// impersonation; auth-service still writes go-api's session row, so the
	// admin's own bearer beside it is refused but on status and stop.
	scope.RefuseLegacyImpersonation(proxy.ImpersonationOn())
	return protection{auth: auth, scope: scope, guard: policy.NewGuard(auth, logger), authSchema: authSchema}, nil
}

// closeComponents releases what buildDeps opened when startup fails later.
func closeComponents(components []lifecycle.Component) {
	for index := len(components) - 1; index >= 0; index-- {
		_ = components[index].Shutdown(context.Background())
	}
}

// NewServer builds the api listener with the full transport stack. The stack
// order, request side first, is: the plane/build provenance stamp (outside
// every handler-chain layer so no response it produces, scope rejection or
// unhandled error, lacks it),
// request id, panic recovery, then scope (the
// org scope and impersonation middlewares, when given), the register
// route's origin check, security headers, CORS, then the mux (and, per route, recovery, deadline, body bound). It
// matches the Python api's request order (src/dev_health_ops/api/
// _middleware.py registers in reverse): OrgIdMiddleware and
// ImpersonationMiddleware run outside SecurityHeadersMiddleware and
// CORSMiddleware, so their own 403 carries neither.
func NewServer(
	cfg config.Config,
	logger *slog.Logger,
	routes []httpapi.Route,
	scope ...func(http.Handler) http.Handler,
) (*httpapi.Server, error) {
	return NewServerWithGate(cfg, logger, routes, nil, scope...)
}

// NewServerWithGate is NewServer with the webhook intake gate, which counts
// intake deliveries ahead of the scope middlewares; a nil gate counts nothing.
func NewServerWithGate(
	cfg config.Config,
	logger *slog.Logger,
	routes []httpapi.Route,
	gate *webhookintake.Gate,
	scope ...func(http.Handler) http.Handler,
) (*httpapi.Server, error) {
	return newServer(cfg, logger, routes, gate, nil, scope...)
}

// newServer is NewServerWithGate whose scope layers also skip the exact routes of scopeExempt
// (AuthProxyConfig.ScopeExemptRoutes): the proxied routes auth-service authenticates.
func newServer(
	cfg config.Config,
	logger *slog.Logger,
	routes []httpapi.Route,
	gate *webhookintake.Gate,
	scopeExempt map[string]bool,
	scope ...func(http.Handler) http.Handler,
) (*httpapi.Server, error) {
	noStore := httpapi.NewNoStoreRoutes(httpapi.AdminRoutes)
	middleware := []func(http.Handler) http.Handler{buildinfo.Stamp(version.Current("api")), pyheaders.UnhandledErrorShape, CloseHTTP10, markScopeExempt(scopeExempt), DecodedPathRouting, noStore.Middleware}
	if gate != nil {
		middleware = append(middleware, intakeGate(gate, cfg.CORSAllowedOrigins))
	}
	if len(scope) > 0 {
		templates, err := httpapi.NewRouteTemplates(routes)
		if err != nil {
			return nil, err
		}
		middleware = append(middleware, policy.RouteProfiles(templates.Match))
	}
	for _, layer := range scope {
		middleware = append(middleware, skipScope(layer))
	}
	middleware = append(middleware, NewOriginValidation(cfg.CORSAllowedOrigins).Wrap, pyheaders.SecurityHeaders, pyheaders.NewCORS(cfg.CORSAllowedOrigins).Wrap)
	return httpapi.NewServer(httpapi.ServerOptions{
		Name:     "api-http",
		Listener: "public",
		// The proxied auth routes' request series exist at 0 before the first request.
		SeedRequestSeries: authProxyRequestSeeds(routes),
		Address:           cfg.APIAddress,
		Logger:            logger,
		Routes:            routes,
		RequestTimeout:    requestTimeout,
		MaxBodyBytes:      maxBodyBytes,
		ErrorWriter:       WriteError,
		NoStore:           noStore,
		// The Python api echoes any non-empty X-Request-ID
		// (api/middleware/correlation_id.py) and routes the raw path, never
		// redirecting one.
		AcceptRequestID:     func(id string) bool { return id != "" },
		StrictPaths:         true,
		MaxHeaderBytes:      maxHeaderBytes,
		MaxHeaderValueCount: maxHeaderValueCount,
		IdleTimeout:         idleTimeout,
		// FastAPI routes declared with @router.get do not answer HEAD.
		ExplicitHead: true,
		// Starlette's Router redirects a trailing-slash variant of a route
		// path (redirect_slashes, on by default in FastAPI) with a 307.
		RedirectSlashes: true,
		// The redirect's scheme honours X-Forwarded-Proto from the peers
		// uvicorn trusts: FORWARDED_ALLOW_IPS, default 127.0.0.1.
		ForwardedAllowIPs: forwardedAllowIPs(),
		Middleware:        middleware,
	})
}

// NewEdgeServer is the billing-edge listener: the deleted Python billing edge
// (dev_health_ops.api.billing_edge:app, CHAOS-6939) was a bare FastAPI app, with none of
// the main app's middleware, so this server carries none of its origin check,
// security headers or CORS, and redirects no slash.
//
// Its transport bounds are the main listener's (maxBodyBytes and the header
// limits, which are uvicorn's and the ingress's): the venue serves the Python
// edge in-process (no uvicorn layer), so it cannot judge an over-limit body or
// head; both listeners refuse them the same way (a named limit of CHAOS-6520).
func NewEdgeServer(cfg config.Config, logger *slog.Logger, routes []httpapi.Route) (*httpapi.Server, error) {
	return httpapi.NewServer(httpapi.ServerOptions{
		Name:                "billing-edge-http",
		Listener:            "billing-edge",
		Address:             cfg.APIBillingEdgeAddress,
		Logger:              logger,
		Routes:              routes,
		RequestTimeout:      requestTimeout,
		MaxBodyBytes:        maxBodyBytes,
		ErrorWriter:         WriteError,
		StrictPaths:         true,
		MaxHeaderBytes:      maxHeaderBytes,
		MaxHeaderValueCount: maxHeaderValueCount,
		IdleTimeout:         idleTimeout,
		ExplicitHead:        true,
		CatchAllMethods:     []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions, http.MethodHead},
		ForwardedAllowIPs:   forwardedAllowIPs(),
		Middleware:          []func(http.Handler) http.Handler{EdgeUnhandledErrorShape, CloseHTTP10, DecodedPathRouting},
	})
}

// forwardedAllowIPs is FORWARDED_ALLOW_IPS as uvicorn reads it: nil when
// unset (uvicorn's default applies), the raw value otherwise.
func forwardedAllowIPs() *string {
	value, ok := os.LookupEnv("FORWARDED_ALLOW_IPS")
	if !ok {
		return nil
	}
	return &value
}

// integrationDiscovery builds the source discovery the integration discover
// route runs, the one implementation the sync config create path shares, on
// the api pool. nil without a pool or a decryptor.
func integrationDiscovery(deps Deps, logger *slog.Logger) schedsync.SourceDiscoveryExecutor {
	if deps.Pool == nil {
		return nil
	}
	var client providerfoundation.HTTPDoer
	if deps.SyncJiraHTTP != nil {
		client = deps.SyncJiraHTTP
	}
	discovery, err := schedsync.NewAPISourceDiscovery(deps.Pool, deps.Decryptor, client, logger, deps.Now)
	if err != nil {
		logger.Error("integration discover: source discovery is unavailable", "error", err)
		return nil
	}
	return discovery
}
