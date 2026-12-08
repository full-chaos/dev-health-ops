package apiservice

import (
	"github.com/full-chaos/dev-health-ops/internal/api/acrcredentials"
	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/githubapp"
	"github.com/full-chaos/dev-health-ops/internal/api/oauthprovider"
	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/acr"
	"github.com/full-chaos/dev-health-ops/internal/auth/accessverify"
	envsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"net/http"

	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/api/billing/stripeclient"
	"github.com/full-chaos/dev-health-ops/internal/api/licensing/processlicense"
	"github.com/full-chaos/dev-health-ops/internal/api/webhookintake"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/joboutbox"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate/schemagate"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	chclickhouse "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/storage/valkey"
	"github.com/jackc/pgx/v5/pgxpool"
	valkeygo "github.com/valkey-io/valkey-go"
)

// contractRoot is webhookintake.LoadJobRegistry's manifest directory,
// relative to the process's own working directory (the dho api image's
// WORKDIR /app, docker/go-worker.Dockerfile's dho target). A var, not a
// const, so a test two directories below the repo root can override it to
// "../../contracts/jobs/v1" -- internal/schedulerservice's own
// testContractRoot convention, restored after the test.
var contractRoot = "contracts/jobs/v1"

// apiDependencyError is a start-up failure at one named construction site. The
// shell logs only a DependencyReason, never an arbitrary error, so without this
// a failing site reached the log as a bare "configure runtime dependencies"
// line with no dependency named. Reason is a bounded constant per site.
type apiDependencyError struct {
	dependency string
	reason     string
	err        error
}

func (e apiDependencyError) Error() string            { return e.dependency + ": " + e.err.Error() }
func (e apiDependencyError) Unwrap() error            { return e.err }
func (e apiDependencyError) DependencyReason() string { return e.reason }

// dependencyFailure logs the failing dependency, its reason and the underlying
// error, and returns the reason-coded error the shell logs again. Every error
// reaching it is free of credentials: the storage opens return a fixed sentinel
// (ErrInvalidConfig), or ErrUnavailable followed by the driver's text with every
// credential component of the DSN redacted (secrets.WithRedactedCause), and the
// other sites return configuration or contract messages that never format a
// secret.
// apiSchemaRecorder reads alembic_version through the api pool (the api role holds SELECT on it); a test swaps it.
var apiSchemaRecorder = func(pool *pgxpool.Pool) schemagate.Recorder { return poolRecorder{pool: pool} }

type poolRecorder struct{ pool *pgxpool.Pool }

func (recorder poolRecorder) RecordedRevisions(ctx context.Context) ([]string, error) {
	return schemagate.PoolRecorded(ctx, recorder.pool)
}

func dependencyFailure(ctx context.Context, logger *slog.Logger, dependency, reason string, err error) error {
	if logger != nil {
		logger.LogAttrs(ctx, slog.LevelError, "api dependency configuration failed",
			slog.String("dependency", dependency),
			slog.String("reason", reason),
			slog.String("error", err.Error()),
		)
	}
	return apiDependencyError{dependency: dependency, reason: reason, err: err}
}

// apiDatabaseCheck and apiValkeyCheck are declared in service.go, alongside
// listenerCheck -- one place names every readiness check this Service
// registers.

// Deps are the shared handles every `api` route area is built from. The api
// Service owns exactly one Postgres pool and one Valkey client; an area
// package (internal/api/<area>, internal/apiservice/<area>) never opens its
// own.
type Deps struct {
	// SyncJiraHTTP is the sync config create path's Jira project discovery
	// HTTP client (nil: the area's default); a test sets one that trusts
	// its fake Jira's certificate.
	SyncJiraHTTP *http.Client
	// Pool is nil when API_DATABASE_URI is not configured (the CHAOS-6269
	// bootstrap has not run yet in this environment). A route needing it
	// answers CodeInternal rather than dereferencing a nil pool; the
	// api_database readiness check is what surfaces the real cause.
	Pool *pgxpool.Pool
	// Valkey is nil under the same "not configured yet" rule as Pool.
	Valkey valkeygo.Client
	// ClickHouse is nil when CLICKHOUSE_URI is not configured. A route area
	// that needs it (internal/api/teamsidentity, CHAOS-6251) answers
	// CodeInternal rather than dereferencing a nil connection; the
	// api_clickhouse readiness check surfaces the real cause.
	ClickHouse driver.Conn
	// Auth and Guard are the protected-route runtime (internal/api/policy),
	// nil without a pool: Auth for routes that check membership themselves,
	// Guard to wrap a handler with its authorization level.
	Auth  *policy.Authenticator
	Guard *policy.Guard
	// AccessVerify is the profile-routed access-token validator; nil when
	// AUTH_ACCESS_TOKEN_ISSUER is unset. When set, Auth routes through it.
	AccessVerify *accessverify.Validator
	// ACRWorkload lets the internal acr routes accept the acr-api workload
	// token; nil refuses every workload token (AUTH_ACR_WORKLOAD_SUBJECT or
	// the issuer is unset).
	ACRWorkload *acr.WorkloadAuth
	// SessionOAuth is the social-login profile client; nil means the
	// providers' real endpoints. A venue test points it at a fake provider.
	SessionOAuth *oauthprovider.Client
	// Probes is the configuration the health probes report on.
	Probes ProbeConfig
	// Telemetry is the telemetry areas' configuration.
	Telemetry TelemetryConfig
	// Producer publishes to the job outbox (webhookintake's GitHub and
	// PagerDuty durable deliveries -- jobcontract.KindWebhookDelivery). Nil under
	// the same "not configured yet" rule as Pool.
	Producer *joboutbox.Producer
	// Decryptor decrypts pagerduty_webhook_bindings.signing_secret_encrypted
	// (wire-compatible with core/encryption.py's encrypt_value/decrypt_value)
	// and is reused by the admin org-deletion route (CHAOS-6306) to read a
	// stored PagerDuty OAuth token before revoking it. Its zero value is a
	// legal, always-failing decryptor -- see buildDeps's own comment on
	// SettingsEncryptionKey below.
	Decryptor providerfoundation.FernetDecryptor
	// GitHubApp and GitHubStateSigner configure the GitHub App install
	// routes (internal/api/githubapp): the App's identity read from
	// GITHUB_APP_* when the api starts, and the GITHUB_APP_STATE_SECRET key, issuer and
	// audience its install state is signed with.
	GitHubApp         githubapp.Config
	GitHubStateSigner githubapp.Signer
	// SSOStateSecret keys the SSO login state (OIDC, OAuth, SAML): SSO_STATE_SECRET only.
	SSOStateSecret string
	// GitHubAppHTTPClient, GitHubAppURL and GitHubAppAPIURL are the install
	// callback's outbound seam: nil/empty in production (github.com and
	// api.github.com, no redirects); the venue oracle points them at a stub.
	GitHubAppHTTPClient *http.Client
	GitHubAppURL        string
	GitHubAppAPIURL     string
	// PagerDuty is the admin org-deletion route's own dependency
	// (CHAOS-6306): the OAuth client config used to revoke a stored token.
	PagerDuty providerfoundation.PagerDutyRevokeConfig
	// HTTPDoer is the client the org-deletion route's PagerDuty revoke call
	// uses; nil means admin.Routes defaults it to a no-redirect client (revokeDoer). A
	// venue test overrides it to reach a fake revoke endpoint from the Go
	// plane too.
	HTTPDoer providerfoundation.HTTPDoer
	// Stripe builds the billing routes' Stripe client (STRIPE_SECRET_KEY);
	// its zero value refuses every call the way the Python api does without
	// the key. BillingConfig is the rest of their configuration.
	Stripe        *stripeclient.Provider
	BillingConfig config.BillingConfig
	// StripeWebhookSecret and LicensePrivateKey are the Stripe webhook's
	// signing secret and license signing key; empty makes the webhook
	// answer the Python api's 500 ("Billing not configured" / no license).
	StripeWebhookSecret secrets.Value
	LicensePrivateKey   secrets.Value
	// StripeSecretKey is STRIPE_SECRET_KEY, read by the billing edge's
	// /health (the billing routes call Stripe through Stripe).
	StripeSecretKey secrets.Value
	// ClickHouseDSN is the org-deletion route's analytics-table purge
	// connection (CHAOS-6306), sourced from CLICKHOUSE_URI -- the same
	// broadly-privileged, unrestricted-posture credential
	// internal/workerservice's own daily/sync/reports jobs already use, NOT
	// deps.ClickHouse/API_CLICKHOUSE_URI (that connection is locked to
	// chclickhouse.APIPosture's closed, exact manifest -- teams/identities
	// only -- so it structurally cannot hold ALTER DELETE on org-deletion's
	// live-discovered purge targets, which grow with every future
	// org_id-bearing table and can never be a fixed enumerated grant list).
	// "" = not configured: the org deletion refuses (503, nothing deleted),
	// as it does for a DSN that cannot connect or a login without SELECT and
	// ALTER DELETE on its database (admin/orgdeletion_clickhouse.go).
	ClickHouseDSN string
	// AuthProxy routes /api/v1/auth/* aggregates to auth-service
	// (AUTH_PROXY_*); the zero value serves every route in go-api.
	AuthProxy AuthProxyConfig
	// ACRAccessProjectScope is EnvACRAccessProjectScope (default off): the ACR
	// principal access read also answers project_scope for an org with no
	// repository inventory, and the ClickHouse readiness check also requires
	// SELECT on projects. See EnvACRAccessProjectScope for the acr
	// DisallowUnknownFields dependency and the roll order.
	ACRAccessProjectScope bool
	// ACRRevoker is the credential revoke route's acr client (EnvACRRevokeURL and its three siblings); nil is not
	// configured, and the route answers 503.
	ACRRevoker acrcredentials.Revoker
	// ACROrgRevoker is the organization revoke of the same client for the admin org disable and delete: nil when
	// ACR_REVOKE_* is unset (they proceed); a set but unusable configuration is a revoker that always fails.
	ACROrgRevoker admin.OrgCredentialRevoker
	// SessionIssuer issues the session and sso routes' token pairs at
	// auth-service when it owns sessions (AUTH_PROXY_SESSIONS); nil mints
	// them in go-api.
	SessionIssuer sessionissue.Issuer
	// Delegator starts and ends the admin impersonation session at auth-service when AUTH_PROXY_IMPERSONATION is on;
	// nil leaves go-api the writer of the session.
	Delegator sessionissue.Delegator
	// OrgReactivator reactivates an organization in auth-service before the
	// admin PATCH writes is_active=true; nil (AUTH_PROXY_ORG_PROVISIONING off)
	// leaves the PATCH as it was.
	OrgReactivator orgreactivate.Reactivator
	// OrgProvisioner sends member, invite and organization delete changes to
	// auth-service; nil (AUTH_PROXY_ORG_PROVISIONING off) leaves go-api the
	// writer.
	OrgProvisioner authprovision.Provisioner
	// OrgDeletionAuth is AUTH_PROXY_URL set: the organization delete asks auth-service to deprovision with
	// AUTH_PROXY_ORG_PROVISIONING off too, through OrgDeprovisioner (nil when the workload inputs are missing or invalid).
	OrgDeletionAuth  bool
	OrgDeprovisioner admin.OrgDeprovisioner
	// ServiceAccountKeys sends the admin service account key verbs to auth-service; nil
	// (AUTH_PROXY_SERVICE_ACCOUNT_KEYS off) answers the key routes 503 config_missing.
	ServiceAccountKeys authprovision.ServiceAccountKeys
	// ServiceAccounts sends the admin service account lifecycle verbs to auth-service; nil
	// (AUTH_PROXY_SERVICE_ACCOUNT_KEYS off) leaves the lifecycle routes unmounted.
	ServiceAccounts authprovision.ServiceAccounts
	// OrgSuspender suspends an organization in auth-service before the admin PATCH writes is_active=false; nil with
	// AUTH_PROXY_ORG_PROVISIONING off.
	OrgSuspender orgreactivate.Suspender
	// OrgState reads the organization's state in auth-service whose revision the two verbs above send; set with them.
	OrgState orgreactivate.StateReader
	// OrgWriter writes the organization row through auth-service when AUTH_ORG_WRITES_OWNED is on; nil leaves go-api the
	// writer of the profile, the onboarding skip, the admin PATCH and is_active.
	OrgWriter orgreactivate.OrgWriter
	// TierIntents delivers the tier intents the billing webhooks and the admin PATCH record, set with OrgWriter; nil
	// leaves them the writers of organizations.tier.
	TierIntents admin.TierIntentDelivery
	// SSOProvidersOwned is AUTH_SSO_PROVIDERS_OWNED: auth-service owns the SSO providers, so the provider routes call it
	// through SSOProviders. SSOProviders is nil when it is off.
	SSOProvidersOwned bool
	SSOProviders      authprovision.SSOProviders
	// SSODomains is the client of auth-service's SSO domain proof routes (AUTH_SSO_DOMAIN_PROOFS on go-api); nil when the
	// switch is off, and then the go-api domain proof routes are not registered.
	SSODomains authprovision.SSODomains
	// SSOOrgEntitled replaces the provider routes' org entitlement read (sso.Deps.OrgEntitled) in tests; nil in production.
	SSOOrgEntitled func(ctx context.Context, orgID string) (bool, error)
	// UsersAdmin is the client of auth-service's user-admin routes, built from
	// the shared workload token; nil when there is none.
	UsersAdmin authprovision.UsersAdmin
	// PlatformRolesOwned is AUTH_PLATFORM_ROLES_OWNED: is_superuser is read
	// from the auth platform role assignments and a public is_superuser write
	// refuses.
	PlatformRolesOwned bool
	// PushLifecycleEvents is EnvPushLifecycleEvents (default off): customer-push
	// token writes also append External Push lifecycle events to the auth
	// outbox, in the same transaction.
	PushLifecycleEvents bool
	// AuthSchema is AUTH_DATABASE_SCHEMA, where the platform role rule reads
	// while PlatformRolesOwned (empty: "auth").
	AuthSchema string
	// Limits is the rate-limit store every limited route counts through
	// (see limitStore); nil means the Valkey-backed store when Valkey is
	// configured, else an in-process one.
	Limits httpapi.CounterStore
	// Invites is the link-mail configuration: the token secret, link base
	// and email sender create_org_invite, e-mail verification and password
	// reset share; the zero value sends no email.
	Invites admin.InviteConfig
	// RegisterLimit is AUTH_REGISTER_LIMIT as read at startup; the zero
	// value is the register route's own default.
	RegisterLimit httpapi.Limit
	// Now is injectable so a test can drive an area's own clock (e.g.
	// admin's keyed rate limiter, CHAOS-6357). Nil means time.Now, the
	// same "nil is the production default" contract every other Now field
	// in this codebase uses.
	Now func() time.Time
	// IntegrationHandoffWait bounds how long the integration sync and
	// backfill routes wait for the scheduler to plan a run (0: 30 s).
	IntegrationHandoffWait time.Duration
}

// TelemetryConfig is TELEMETRY_ENDPOINT (where /telemetry/report sends) and
// the Valkey DSN product-telemetry batches are appended to ("" = no stream:
// batches are accepted with stream "disabled").
type TelemetryConfig struct {
	Endpoint  string
	ValkeyURI string
}

// ProbeConfig is what /health, /ready and /health/workers check beyond
// deps.Pool/deps.ClickHouse (both already carried on Deps itself): the
// Valkey DSN ("" = not configured) and EXPECTED_WORKER_GROUPS (nil =
// unset). ClickHouse has no DSN field here on purpose -- CHAOS-6310 r1:
// the health check reuses deps.ClickHouse (the api's own dedicated login),
// never a second connection from a separate generic DSN.
type ProbeConfig struct {
	ValkeyURI            string
	ExpectedWorkerGroups *[]string
}

// pgxpoolComponent closes the pool on shutdown. Start performs no I/O, for
// the same reason internal/auth/authstore.Postgres.Open does not: a
// configured-but-unreachable database must not block process startup --
// readiness is re-answered live by the registered check, not by Start.
type pgxpoolComponent struct {
	pool *pgxpool.Pool
	// posture runs on pool, so Shutdown stops it (its running execution ends and logs) first.
	posture *postgres.CachedPostureCheck
}

func (p *pgxpoolComponent) Name() string { return "api-postgres" }

func (p *pgxpoolComponent) Start(context.Context) error { return nil }

func (p *pgxpoolComponent) Shutdown(context.Context) error {
	p.Release()
	return nil
}

// Release stops the posture check, then closes the pool; the runtime calls it when it never
// started this component.
func (p *pgxpoolComponent) Release() {
	if p.posture != nil {
		p.posture.Close()
	}
	if p.pool != nil {
		p.pool.Close()
	}
}

// valkeyComponent closes the client on shutdown.
type valkeyComponent struct{ client valkeygo.Client }

func (v *valkeyComponent) Name() string { return "api-valkey" }

func (v *valkeyComponent) Start(context.Context) error { return nil }

func (v *valkeyComponent) Shutdown(context.Context) error {
	if v.client != nil {
		v.client.Close()
	}
	return nil
}

// clickHouseComponent closes the connection on shutdown.
type clickHouseComponent struct{ conn driver.Conn }

func (c *clickHouseComponent) Name() string { return "api-clickhouse" }

func (c *clickHouseComponent) Start(context.Context) error { return nil }

func (c *clickHouseComponent) Shutdown(context.Context) error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// buildDeps opens the pool and the Valkey client this process needs for the
// route areas mounted under `dho api`, and registers a readiness check for
// each ONLY when it is configured -- matching CHAOS-6244's original acr
// wiring exactly (RegisterRequired lived inside the same `if …Configured()`
// block, never outside it). Neither is required to be configured: a
// deployment that has not yet run the CHAOS-6269 bootstrap, or a route area
// that needs neither, still starts and reports /readyz 200 -- the container
// smoke test runs `dho api` with no database or Valkey configured at all and
// asserts exactly that. A route area that DOES need a dependency but finds
// it unconfigured answers CodeInternal on the route itself (Deps.Pool/.Valkey
// is nil), not by making the whole process permanently unready.
//
// The Postgres check, when registered, is postgres.CheckAPIAuthorization
// (api_authorization.go), not a bare Ping: it proves the login is the
// declared api role AND holds EXACTLY apiPosture()'s privilege manifest, no
// more and no less -- the same posture-proof shape domainPosture/
// coordinatorPosture already use for the River runtime roles. Every route PR
// that adds a table this Service reads or writes adds it to apiPosture() in
// the same PR (CHAOS-6244's own rule, restated in api_authorization.go's doc
// comment).
func buildDeps(
	ctx context.Context,
	cfg config.Config,
	registry *health.Registry,
	logger *slog.Logger,
	authProxy AuthProxyConfig,
	acrProjectScope bool,
) (Deps, []lifecycle.Component, error) {
	deps := Deps{AuthProxy: authProxy, ACRAccessProjectScope: acrProjectScope}
	var components []lifecycle.Component

	// LicenseManager.initialize() (CHAOS-6663): the process-wide install
	// license, verified once here as the Python lifespan does. It never
	// stops start-up; anything short of a license in force is the community
	// tier, logged with its reason.
	processlicense.Install(ctx, envsecrets.ProcessLookup, logger, time.Now().Unix())

	// verify_rate_limit_config: a deployment that serves the limited routes
	// (it has its database) must count them in the shared store outside
	// development, else every limit is per replica. A process with no
	// database configured (the pre-bootstrap shape) serves none of them and
	// still starts.
	if cfg.APIDatabaseURI.Configured() && !cfg.ValkeyURI.Configured() && !developmentEnvironment(envsecrets.ProcessLookup) {
		return Deps{}, nil, dependencyFailure(ctx, logger, "api_rate_limiter", "api_rate_limiter_shared_store_required", errSharedLimiterRequired)
	}

	if cfg.APIDatabaseURI.Configured() {
		pool, err := postgres.New(ctx, postgres.DefaultConfig(cfg.APIDatabaseURI.Reveal()))
		if err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "api_postgres", "api_postgres_open_failed", err)
		}
		// A database behind this build is refused before anything is registered; the gate logs its own line.
		if err := schemagate.Enforce(ctx, logger, "api", apiSchemaRecorder(pool)); err != nil {
			pool.Close()
			return Deps{}, nil, dependencyFailure(ctx, nil, "api_postgres", "api_schema_behind", err)
		}
		deps.Pool = pool
		poolComponent := &pgxpoolComponent{pool: pool}
		components = append(components, poolComponent)
		// CHAOS-6765: the whole-catalog posture query takes 1.4-1.9 s on the
		// production catalog against the registry's 2 s per-check bound, so a
		// per-probe check flapped readiness. The cached check runs it
		// single-flight off the probe's deadline and serves a passing answer
		// for a bounded window (see postgres.CachedPostureCheck).
		apiPosture, err := apiPostureFor(authProxy, envsecrets.ProcessLookup)
		if err != nil {
			pool.Close()
			return Deps{}, nil, dependencyFailure(ctx, logger, "api_platform_roles_owned", "api_platform_roles_owned_config_invalid", err)
		}
		postureCheck := postgres.NewCachedPostureCheck(
			pool, cfg.APIDatabaseRole, cfg.RiverDatabaseSchema, apiPosture,
			postgres.PostureCheckOptions{Logger: logger},
		)
		poolComponent.posture = postureCheck
		if err := registry.RegisterRequired(apiDatabaseCheck, postureCheck.Check); err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "api_postgres", "api_postgres_check_register_failed", err)
		}

		jobRegistry, err := webhookintake.LoadJobRegistry(contractRoot)
		if err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "webhook_job_registry", "api_job_registry_load_failed", fmt.Errorf("load job contracts for webhook intake: %w", err))
		}
		producer, err := joboutbox.NewProducer(pool, jobRegistry)
		if err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "webhook_outbox_producer", "api_outbox_producer_failed", fmt.Errorf("build webhook intake job outbox producer: %w", err))
		}
		deps.Producer = producer
		// SettingsEncryptionKey unconfigured leaves Decryptor at its zero
		// value: PagerDuty's route needs it at request time and answers 500
		// there (the same "not yet bootstrapped" shape as an unconfigured
		// Pool/Valkey) -- it must not stop the whole process from starting.
		if cfg.SettingsEncryptionKey.Configured() {
			decryptor, err := providerfoundation.NewFernetDecryptor(cfg.SettingsEncryptionKey, cfg.SettingsEncryptionSalt.Reveal())
			if err != nil {
				return Deps{}, nil, dependencyFailure(ctx, logger, "webhook_secret_decryptor", "api_secret_decryptor_failed", fmt.Errorf("build webhook intake secret decryptor: %w", err))
			}
			// One round trip derives the settings key now, so no request does.
			_, _ = decryptor.Encrypt([]byte("warm"))
			deps.Decryptor = decryptor
		}
	}

	if cfg.ValkeyURI.Configured() {
		client, err := valkey.Open(ctx, valkey.DefaultConfig(cfg.ValkeyURI.Reveal()))
		if err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "api_valkey", "api_valkey_open_failed", err)
		}
		deps.Valkey = client
		components = append(components, &valkeyComponent{client: client})
		if err := registry.RegisterRequired(apiValkeyCheck, func(ctx context.Context) error {
			return client.Do(ctx, client.B().Ping().Build()).Error()
		}); err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "api_valkey", "api_valkey_check_register_failed", err)
		}
	}

	if cfg.APIClickHouseURI.Configured() {
		conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(cfg.APIClickHouseURI.Reveal()))
		if err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "api_clickhouse", "api_clickhouse_open_failed", err)
		}
		deps.ClickHouse = conn
		components = append(components, &clickHouseComponent{conn: conn})
		if err := registry.RegisterRequired(apiClickHouseCheck, func(checkCtx context.Context) error {
			return chclickhouse.CheckAPIClickHouseAuthorizationFor(checkCtx, conn, acrProjectScope)
		}); err != nil {
			return Deps{}, nil, dependencyFailure(ctx, logger, "api_clickhouse", "api_clickhouse_check_register_failed", err)
		}
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "api dependencies configured",
		slog.Bool("postgres_configured", deps.Pool != nil),
		slog.Bool("valkey_configured", deps.Valkey != nil),
		slog.Bool("clickhouse_configured", deps.ClickHouse != nil),
		slog.Bool("webhook_outbox_producer_configured", deps.Producer != nil),
		slog.Bool("webhook_secret_decryptor_configured", deps.Pool != nil && cfg.SettingsEncryptionKey.Configured()),
	)
	return deps, components, nil
}

// platformRoles is how the go-api users reads take is_superuser.
func (d Deps) platformRoles() policy.PlatformRoleRead {
	return policy.PlatformRoleRead{Owned: d.PlatformRolesOwned, AuthSchema: d.AuthSchema}
}
