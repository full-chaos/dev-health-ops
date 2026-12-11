// Package config defines the shared runtime-shell configuration contract.
package config

import (
	"fmt"
	"log/slog"
	"net"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/dsnclass"
	"github.com/full-chaos/dev-health-ops/internal/platform/netaddr"
	"github.com/full-chaos/dev-health-ops/internal/platform/queuecontrol"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// DefaultShutdownTimeout is the shutdown grace used when neither
// --shutdown-timeout nor DEV_HEALTH_SHUTDOWN_TIMEOUT is supplied. The worker
// compares against it to tell an unset timeout from one an operator chose.
const DefaultShutdownTimeout = 30 * time.Second

// APIServiceName is the service identity of `dho api`, the Go HTTP api. Its
// options (--api-addr, --cors-allowed-origins) are scoped to it, so no other
// binary advertises or parses them.
const APIServiceName = "dev-health-api"

const (
	defaultAPIAddress = ":8000"
	// defaultCORSAllowedOrigins is the Python api's own default
	// (src/dev_health_ops/api/_middleware.py _DEFAULT_CORS_ORIGINS).
	defaultCORSAllowedOrigins = "http://localhost:3000"
	// defaultJWTIssuer and defaultJWTAudience are the Python api's own
	// JWT_ISSUER/JWT_AUDIENCE defaults (api/services/auth.py).
	defaultJWTIssuer   = "dev-health-ops"
	defaultJWTAudience = "dev-health-api"
)

const (
	defaultHTTPAddress       = ":8080"
	defaultShutdownTimeout   = DefaultShutdownTimeout
	maximumShutdownTimeout   = 3 * time.Hour
	defaultHealthCheckTimout = 2 * time.Second
	// defaultQueueTelemetryTimeout mirrors
	// internal/storage/river/riverstore's own default of the same value and
	// name -- CHAOS-5615. It is the STARTING point only; QueueTelemetryTimeout
	// is always floored at HealthCheckTimeout below, so raising the health
	// check budget alone (the CHAOS-5615 prod workaround) also raises this.
	defaultQueueTelemetryTimeout = 2 * time.Second
	// maximumQueueTelemetryTimeout matches riverstore's own hard cap
	// (maximumQueueTelemetryTimeout in internal/storage/river/telemetry.go) --
	// a value above it would pass config.Load only to be refused later by
	// riverstore.NewQueueTelemetrySampler.
	maximumQueueTelemetryTimeout = 30 * time.Second
	// defaultPreclaimReadinessTimeout bounds the worker's preclaim-readiness
	// retry budget: how long the process keeps retrying required checks that
	// are only failing because they timed out, before giving up and exiting.
	// A fleet-wide roll that restarts every go-worker group's Deployments at
	// once (a helm upgrade touching every group plus the API) was observed
	// putting posture checks past their per-check timeout for close to four
	// minutes while Postgres and its pooler absorbed twelve replicas'
	// simultaneous connection storms; a healthy worker was ready again as
	// soon as that contention cleared. Five minutes gives that recovery
	// headroom above the observed worst case rather than sitting right at
	// its edge, while still bounding a genuinely stuck worker to one restart
	// per five minutes instead of a tight crash loop.
	defaultPreclaimReadinessTimeout = 5 * time.Minute
	// minimumPreclaimReadinessTimeout keeps the budget from being configured
	// below a single check attempt, which would make retrying pointless.
	minimumPreclaimReadinessTimeout = 1 * time.Second
	// maximumPreclaimReadinessTimeout bounds how long an operator can widen
	// the budget: past this, a genuinely broken dependency would hold a
	// replica in an unready-but-not-yet-failed state for longer than most
	// rollout tooling waits before flagging the rollout itself as stuck.
	maximumPreclaimReadinessTimeout = 30 * time.Minute
	defaultDomainMaxConns           = 4
	defaultQueueMaxConns            = 2
	// 2 matches the checked-in per-process coordinator_max_connections in
	// deploy/go-workers/deployment.json for every coordinator process today
	// (reconciler, scheduler, worker-operator).
	defaultCoordinatorMaxConns = 2
	// A ByArgs unique insert dedupes into a finalized row with the same key
	// while that row exists. Every value stays below the 30-day
	// WORKER_JOB_TERMINAL_RETENTION_DAYS outbox prune. Completed and cancelled
	// keep River's own defaults; discarded stays one day below the prune, so a
	// row that finalized within a day of its delivery is cleaned within one
	// cleaner interval of the prune that frees its key. riverstore's
	// DefaultMaintenanceConfig reads these same constants.
	DefaultCompletedJobRetention  = 24 * time.Hour
	DefaultCancelledJobRetention  = 24 * time.Hour
	DefaultDiscardedJobRetention  = 29 * 24 * time.Hour
	DefaultRiverJobCleanerTimeout = 30 * time.Second
	// defaultSyncObservationTimeout mirrors syncreconciler's own unconfigured
	// default (CHAOS-4092) so a deployment that never sets the override sees
	// no behavior change from this option's introduction.
	defaultSyncObservationTimeout = 2 * time.Second
	// DefaultSyncObservationTimeout exports the same value for callers that
	// need to tell "the reconciler's own baked-in fallback" apart from an
	// operator's genuine SYNC_OBSERVATION_TIMEOUT override (CHAOS-4239):
	// Load never leaves SyncObservationTimeout at Go's zero value for the
	// reconciler service, so a bare "!= 0" check cannot make that
	// distinction on its own. See internal/reconcilerservice/dependencies.go.
	DefaultSyncObservationTimeout = defaultSyncObservationTimeout
	// defaultGithubTestsMaxArtifactBytes mirrors providersync's own unconfigured
	// default (githubTestsMaxDownloadSize) so a deployment that never sets the
	// override sees no behavior change from this option's introduction
	// (CHAOS-4315/CHAOS-4185 interaction fix).
	defaultGithubTestsMaxArtifactBytes = 100 << 20
	defaultRiverDatabaseSchema         = "river"
	defaultDomainDatabaseRole          = "devhealth_domain"
	defaultQueueDatabaseRole           = "devhealth_queue"
	// The coordinator role of the CHAOS-3033 Option B split. Provisioned
	// alongside the other two by docker/init-extra-dbs.sh (local dev) and
	// scripts/worker/provision_river_roles.sql (deployed environments).
	defaultCoordinatorDatabaseRole = "devhealth_coordinator"
	// The dho api Service's own write-capable Postgres role (CHAOS-6269,
	// spec.md §4.4). Not a River runtime role -- api never opens a River
	// pool -- but provisioned by the SAME script (provision_river_roles.sql)
	// and read back through the SAME RolePosture/CheckRolePosture readiness
	// machinery as the three River roles, so it shares their naming and
	// distinctness conventions.
	defaultAPIDatabaseRole = "devhealth_api"
	defaultStreamReplicas  = 1
	// The OpenTelemetry defaults mirror src/dev_health_ops/tracing.py exactly,
	// so a sync run crossing the Python/Go boundary is sampled consistently.
	defaultOTelServiceName    = "dev-health-ops"
	defaultOTelEnvironment    = "production"
	defaultOTelEndpoint       = "localhost:4317"
	defaultOTelSampleRate     = 0.1
	localStatusMappingPath    = "/app/config/status_mapping.yaml"
	localComplexityConfigPath = "/app/config/complexity.yaml"
)

const (
	devHealthEnv = "DEV_HEALTH_ENV"
)

// QueueControlMode is defined in queuecontrol so that internal/storage/postgres
// can name it without importing this package (and the ClickHouse driver).
type QueueControlMode = queuecontrol.Mode

const (
	QueueControlDirect      = queuecontrol.Direct
	QueueControlSession     = queuecontrol.Session
	QueueControlTransaction = queuecontrol.Transaction
)

// Spec describes the immutable configuration surface of one executable.
type Spec struct {
	Service string
	// Profile is already resolved and validated by the caller; config does not
	// own profile selection (CHAOS-3875).
	Profile       string
	RequireQueues bool
	// Queues is flag-only on purpose (CHAOS-3875): every deploy artifact passes
	// --queues, so a parallel environment path would only be a second way to
	// say the same thing.
	Queues []string
	// Overrides carries the values the operator supplied as flags, keyed by the
	// environment variable each flag shadows. Resolution is flag > env >
	// default: an override is consulted first and the environment is the
	// 12-factor fallback beneath it.
	//
	// This is precedence, not a conflict: CHAOS-4020 moves deployed
	// configuration into `command:` while host .env files still carry the old
	// variables, and a configuration that hard-failed whenever both surfaces
	// named the same setting could not be rolled out one surface at a time.
	// The shadowed environment value is reported at startup instead.
	Overrides map[string]string
	LookupEnv secrets.LookupEnv
}

// Config contains typed runtime settings. Sensitive values use secrets.Value,
// which redacts itself from formatting, slog, and JSON.
// minPurposeStateSecretLength is the floor of SSO_STATE_SECRET and GITHUB_APP_STATE_SECRET.
const minPurposeStateSecretLength = 32

type Config struct {
	Service string
	Profile string
	Queues  []string
	// WorkerInstanceID is generated once inside the process and is the one
	// River client's attempted_by identity.
	WorkerInstanceID string
	// WorkerQueueConcurrency is populated from the selected deployment group
	// and must cover Worker Queues exactly. Worker families may use it, but they
	// must not define queue capacity in application code.
	WorkerQueueConcurrency map[string]int
	// WorkerGroup is an observability identity only. It never selects queues or
	// changes handler construction.
	WorkerGroup string
	// EnvOnlySettings names the settings that were resolved from the
	// environment even though a canonical flag exists for them. The shell warns
	// about each at startup so a deployment still configured the old way is
	// visible rather than merely working.
	EnvOnlySettings []string

	HTTPAddress string
	// UnreclaimableSweepMode is the resolved off|shadow|active choice for the
	// reconciler's unreclaimable-dispatching sweep. Flag wins over env; empty
	// means neither was supplied and the sweep uses its shadow default.
	UnreclaimableSweepMode string
	ShutdownTimeout        time.Duration
	// ShutdownTimeoutExplicit records whether ShutdownTimeout came from the
	// operator rather than the package default. The worker's drain budget is
	// ShutdownTimeout minus a finalization buffer and must cover the longest
	// selected job timeout, which the 30s default cannot do for any real queue
	// selection -- so an unset timeout is derived from the selection instead of
	// failing every default-configured worker (CHAOS-3873).
	ShutdownTimeoutExplicit bool
	HealthCheckTimeout      time.Duration
	// QueueTelemetryTimeout bounds the River queue-telemetry query
	// (riverstore.QueueTelemetryConfig.QueryTimeout) -- CHAOS-5615. It is
	// always at least HealthCheckTimeout (floored in Load below): a telemetry
	// query cannot need less time than the readiness probe budget it runs
	// inside without simply being cut off by the probe's own deadline first.
	QueueTelemetryTimeout time.Duration
	// PreclaimReadinessTimeout bounds the worker's preclaim-readiness retry
	// budget: how long Start keeps retrying required checks that are only
	// timing out (never a check that ran to completion and reported a real
	// mismatch) before it gives up and exits. It is never allowed below
	// HealthCheckTimeout: a budget shorter than a single check attempt could
	// never accommodate even one retry.
	PreclaimReadinessTimeout time.Duration
	LogLevel                 slog.Level
	// NonNativeClickHouseKeys names each ClickHouse service DSN key that holds an http or https DSN. Load accepts
	// it; ObserveNonNativeClickHouse reports it.
	NonNativeClickHouseKeys []string
	// ClickHouseHostProblems names each native ClickHouse service DSN key whose address list loads but holds an address
	// with no usable host (CHAOS-14275, D6465: a form that loaded before keeps loading). ObserveNonNativeClickHouse reports it.
	ClickHouseHostProblems []ClickHouseHostProblem

	DomainDatabaseURI      secrets.Value
	QueueDatabaseURI       secrets.Value
	CoordinatorDatabaseURI secrets.Value
	// APIDatabaseURI is the dho api Service's own connection (CHAOS-6269).
	// Optional here for the same reason CoordinatorDatabaseURI is: only the
	// api Service requires it, and it enforces that itself at its own
	// startup -- an unconditional requirement here would fail every other
	// binary's Load() over a DSN it never uses.
	APIDatabaseURI secrets.Value
	ClickHouseURI  secrets.Value
	// APIClickHouseURI is the dho api Service's own ClickHouse connection
	// (CHAOS-6310), a dedicated write login distinct from the shared
	// CLICKHOUSE_URI every other binary reads -- the same "one Service, one
	// dedicated role" shape APIDatabaseURI already established for Postgres
	// (CHAOS-6269). Optional here for the identical reason: only the api
	// Service requires it, enforced at its own startup, never here.
	APIClickHouseURI secrets.Value
	// Successful resolution previously left only a boolean ("*_database_configured")
	// observable -- which of the two DSN forms was actually honored, and
	// which database an operator's config ultimately reaches, was invisible
	// at Info. Neither field ever carries a credential: Form is the literal
	// "uri" or "components"; Name is the identifier segment of the already-
	// assembled DSN (its URL path with the leading "/" trimmed), the same
	// value a bare `psql`/`clickhouse-client` invocation would show in its
	// own prompt, never the DSN itself.
	DomainDatabaseForm      string
	DomainDatabaseName      string
	QueueDatabaseForm       string
	QueueDatabaseName       string
	CoordinatorDatabaseForm string
	CoordinatorDatabaseName string
	APIDatabaseForm         string
	APIDatabaseName         string
	ClickHouseForm          string
	ClickHouseName          string
	APIClickHouseForm       string
	APIClickHouseName       string
	ValkeyURI               secrets.Value
	SettingsEncryptionKey   secrets.Value
	SettingsEncryptionSalt  secrets.Value
	PagerDutyOAuthClientID  secrets.Value
	PagerDutyOAuthSecret    secrets.Value
	// PagerDutyOAuthRedirectURI is PAGER_DUTY_REDIRECT_URI, unused by the
	// client-credentials (self-hosted) flow, "" when unset -- Python's own
	// `os.getenv("PAGER_DUTY_REDIRECT_URI", "")`. Not a secret: it is the
	// public callback URL PagerDuty redirects back to.
	PagerDutyOAuthRedirectURI string
	// StripeSecretKey is STRIPE_SECRET_KEY, the Stripe API key the billing
	// routes of dho api call Stripe with (the Python api's same variable).
	StripeSecretKey secrets.Value
	// StripeWebhookSecret is STRIPE_WEBHOOK_SECRET, the signing secret the
	// Stripe webhook verifies event signatures with (the Python api's same
	// variable).
	StripeWebhookSecret secrets.Value
	// LicensePrivateKey is LICENSE_PRIVATE_KEY, the base64 Ed25519 seed the
	// Stripe webhook signs org licenses with (the Python api's same
	// variable).
	LicensePrivateKey secrets.Value

	QueueDatabaseMode           QueueControlMode
	CoordinatorDatabaseMode     QueueControlMode
	RiverDatabaseSchema         string
	DomainDatabaseRole          string
	QueueDatabaseRole           string
	CoordinatorDatabaseRole     string
	APIDatabaseRole             string
	DomainTransactionPooler     bool
	DomainDatabaseMaxConns      int32
	QueueDatabaseMaxConns       int32
	CoordinatorDatabaseMaxConns int32
	CompletedJobRetention       time.Duration
	CancelledJobRetention       time.Duration
	DiscardedJobRetention       time.Duration
	RiverJobCleanerTimeout      time.Duration
	// SyncObservationTimeout bounds the sync-dispatch mutation pipeline's
	// outer per-step envelope (reconciler-only). CHAOS-4092 introduced this
	// override when exceeding it was still fatal to the whole process,
	// exactly as the hardcoded 2s was; CHAOS-4239 changed that underlying
	// behavior structurally -- syncreconciler.Loop no longer tears the
	// process down for this. Each pipeline stage now runs under its own
	// bounded budget (syncreconciler.DefaultStageBudgets), the composed
	// envelope is derived from their sum (see dependencies.go), and
	// exceeding EITHER a stage's own budget or this outer envelope degrades
	// only that tick (syncreconciler.ErrDegradedStage /
	// syncreconciler.ErrStepEnvelopeExceeded -- logged, counted, self-healing
	// on the next tick that fits) instead of exiting the process. This
	// option still lets an operator override the composed default in place
	// of a redeploy, honored even when it undercuts the composition (WARNed,
	// not rejected). It remains a liveness knob, not a correctness one:
	// syncreconciler.LoopConfig.validate bounds it to [10ms, 30s] regardless
	// of what is configured here.
	SyncObservationTimeout time.Duration
	// SyncObservationTimeoutExplicit is true only when SYNC_OBSERVATION_TIMEOUT /
	// --sync-observation-timeout was actually present in the environment/CLI
	// (CHAOS-4239). SyncObservationTimeout alone cannot tell "the operator
	// explicitly chose this value" apart from "nobody configured anything and
	// Load's own fallback (defaultSyncObservationTimeout) filled it in" --
	// both produce the identical 2s. A caller that needs that distinction
	// (internal/reconcilerservice/dependencies.go, composing the mutation
	// loop's outer envelope from syncreconciler.DefaultStageBudgets instead)
	// reads this field rather than comparing the value to a sentinel, which
	// would silently ignore an operator who deliberately chose exactly the
	// package default and would need hand-updating every time that default
	// number changed.
	SyncObservationTimeoutExplicit bool

	// APIAddress is the host:port of the api listener (dho api only; empty for
	// every other service). The operator listener stays on HTTPAddress.
	APIAddress string
	// APIBillingEdgeAddress is the host:port of the billing-edge listener
	// (dho api only): the Stripe webhook, /health in the Python billing
	// edge's shape, and a 404 for everything else. Empty = the listener is
	// off.
	APIBillingEdgeAddress string
	// APIInternalAddress is the host:port of the internal listener (dho api
	// only, CHAOS-7181): the unauthenticated /api/v1/internal/* routes, on a
	// port no Ingress routes to (the NetworkPolicy is the auth boundary). The
	// public api listener never serves those paths. Empty = the listener is
	// off and those paths answer nowhere.
	APIInternalAddress string
	// QueryAPIAddress is the host:port of the query routes' listener and
	// QueryAPIInternalAddress that of the internal one (dho query-api only; empty
	// otherwise, and the internal one empty means no internal listener).
	QueryAPIAddress         string
	QueryAPIInternalAddress string
	// QueryAPIInternalAllowedCIDRs (D2953) restricts the internal listener to a
	// peer address inside one of these CIDRs, checked at accept time. nil (the
	// zero value) means QUERY_API_INTERNAL_ALLOWED_CIDRS was unset -- no
	// restriction beyond whatever network segmentation already exists.
	QueryAPIInternalAllowedCIDRs []*net.IPNet
	// QueryAPIMCPAddress is the host:port of the MCP caller-class listener
	// (CHAOS-7085; empty means no MCP listener) and QueryAPIMCPAllowedCIDRs its
	// accept-time peer allowlist (nil = unset, no restriction beyond the
	// network's own segmentation).
	QueryAPIMCPAddress      string
	QueryAPIMCPAllowedCIDRs []*net.IPNet
	// Setting resolves one declared setting of the service (flag > environment),
	// for code that reads settings by name (dho query-api's route builders). It
	// answers only for a name declared for this service or for every service, so
	// an undeclared read returns no value instead of reaching the environment. Nil
	// on a service that has no such reader.
	Setting func(name string) (string, bool)
	// CORSAllowedOrigins is the api's CORS allow-list, parsed exactly as the
	// Python api parses CORS_ALLOWED_ORIGINS: comma-separated, entries trimmed,
	// empty entries dropped (dho api only).
	CORSAllowedOrigins []string
	// SSOStateSecret and GitHubAppStateSecret (SSO_STATE_SECRET,
	// GITHUB_APP_STATE_SECRET) key the SSO login state and the GitHub App
	// install state, one key per purpose. Optional (dho api only).
	SSOStateSecret       secrets.Value
	GitHubAppStateSecret secrets.Value
	// LinkTokenSecret signs invite, verification and reset link tokens;
	// LinkTokenSecretPrevious is a retired signing key still accepted during a
	// rotation overlap (dho api only). Both are optional.
	LinkTokenSecret         secrets.Value
	LinkTokenSecretPrevious secrets.Value
	// APIJWTIssuer and APIJWTAudience are JWT_ISSUER and JWT_AUDIENCE (dho api
	// only): the claims of the GitHub App install state token.
	APIJWTIssuer   string
	APIJWTAudience string
	// APIExpectedWorkerGroups is EXPECTED_WORKER_GROUPS for the api's
	// /health/workers (dho api only): nil when the variable is unset (no Go
	// fleet declared), else its comma-separated, trimmed, non-empty entries
	// -- possibly none, which the route treats as a misconfiguration.
	APIExpectedWorkerGroups *[]string
	// APIBilling is the billing routes' non-secret configuration (dho api
	// only), read from the variables the Python api reads.
	APIBilling BillingConfig
	// OperationalBridgeTimeout is CHAOS-6279's sole survivor from the
	// deleted worker-operational-bridge trio (URL/Token/AllowInsecure) --
	// nothing sends a bridge call any more (CHAOS-5320 deleted the Python
	// HTTP bridge; CHAOS-6279 deleted the Go client-side config that used
	// to point at it), but this duration is still consumed as a plain HTTP
	// client timeout by the billing email sender and the native heartbeat
	// dispatcher (internal/workerservice/operational.go). Kept, unrenamed,
	// to avoid unrelated env-var churn for those two callers.
	OperationalBridgeTimeout time.Duration
	StreamConfiguredReplicas int

	// TelemetryEndpoint is the phone-home receiver the native heartbeat
	// dispatcher POSTs to (internal/jobs/system.NativeHeartbeatDispatcher);
	// empty means "record the heartbeat locally only", same as the Python
	// implementation it replaced. Unlike OperationalBridge*, this is an
	// external, possibly-public URL, not an internal service -- no
	// loopback/private-network restriction applies to it.
	TelemetryEndpoint string
	// TelemetryInstanceID identifies this deployment to the phone-home
	// receiver across restarts; "unknown" when unset. It is an
	// operator-configured deployment identity, unrelated to
	// WorkerInstanceID (the per-process River client identity generated
	// above).
	TelemetryInstanceID string

	// WorkerGithubWorkItemsStatusMappingPath is the explicit production path of
	// the Python-parity status mapping. Production has no source-relative
	// default; a local deployment falls back to the artifact packaged at a fixed
	// image path. internal/workerservice validates it and rejects ambient
	// STATUS_MAPPING_PATH overrides.
	//
	// WorkerGithubWorkItemsInvestmentConfigPath is DEPRECATED and ignored: the
	// investment rule classifier it configured is gone (CHAOS-9200). The setting
	// is still accepted so a deployment that sets it keeps starting.
	WorkerGithubWorkItemsStatusMappingPath    string
	WorkerGithubWorkItemsInvestmentConfigPath string

	// WorkerRemainingComplexityConfigPath is the complexity.yaml the native
	// ComplexityExecutor (CHAOS-4291) loads its include/exclude globs and
	// thresholds from -- the same file the Python job reads
	// (src/dev_health_ops/config/complexity.yaml). Same shape as the two
	// work-items paths above: no source-relative default in production, only
	// the fixed image path docker/go-worker.Dockerfile copies it to.
	WorkerRemainingComplexityConfigPath string

	// WorkerGithubTestsMaxArtifactBytes overrides the github cicd/tests
	// route's per-artifact download cap (WORKER_GITHUB_TESTS_MAX_ARTIFACT_BYTES,
	// default defaultGithubTestsMaxArtifactBytes -- providersync's own
	// githubTestsMaxDownloadSize). A legitimate repo shape (e.g. a large
	// nightly test bundle) can exceed the default without the download itself
	// being broken; before this existed the only remedy was a rebuild
	// (CHAOS-4315/CHAOS-4185 interaction fix).
	WorkerGithubTestsMaxArtifactBytes int
}

// Load reads and validates explicit process arguments plus environment-backed
// dependencies. A command argument and its environment fallback may not both
// be set.
func Load(spec Spec) (Config, error) {
	environment := spec.LookupEnv
	if environment == nil {
		environment = secrets.ProcessLookup
	}
	if err := validateOverrides(spec.Overrides); err != nil {
		return Config{}, err
	}
	lookup := layeredLookup(spec.Overrides, environment)

	cfg := Config{Service: spec.Service}
	cfg.EnvOnlySettings = envOnlySettings(spec, environment)
	if err := validateName("service", cfg.Service); err != nil {
		return Config{}, err
	}

	cfg.HTTPAddress = envOrDefault(lookup, "DEV_HEALTH_HTTP_ADDR", defaultHTTPAddress)
	if _, _, err := net.SplitHostPort(cfg.HTTPAddress); err != nil {
		return Config{}, fmt.Errorf(
			"%s must be a host:port address", settingLabel("DEV_HEALTH_HTTP_ADDR"),
		)
	}

	var err error
	cfg.ShutdownTimeout, err = durationEnv(
		lookup,
		"DEV_HEALTH_SHUTDOWN_TIMEOUT",
		defaultShutdownTimeout,
		500*time.Millisecond,
		maximumShutdownTimeout,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.ShutdownTimeoutExplicit = settingConfigured(lookup, "DEV_HEALTH_SHUTDOWN_TIMEOUT")
	// CHAOS-4005's sweep resolves through the same layered lookup as every
	// other setting: --unreclaimable-sweep is an override keyed by
	// SYNC_UNRECLAIMABLE_SWEEP, so flag > env > default falls out of the shared
	// mechanism rather than a private branch. Empty means neither surface
	// supplied a value and ParseSweepMode applies the shadow default.
	cfg.UnreclaimableSweepMode = strings.TrimSpace(
		envOrDefault(lookup, "SYNC_UNRECLAIMABLE_SWEEP", ""),
	)
	// CHAOS-4054: these default to the artifacts every worker image ships
	// (docker/go-worker.Dockerfile copies both into /app/config in the runtime
	// stage). They used to default only under the local all-routes preset,
	// because outside it the work-item route was switched off and never needed
	// them. With capability always on, a worker that consumes the provider-unit
	// queue must be able to serve the work-item family, so the default has to
	// hold everywhere the binary runs — a deployment that leaves these unset is
	// not opting out of anything, it is running the image that has them.
	cfg.WorkerGithubWorkItemsStatusMappingPath = envOrDefault(
		lookup,
		"WORKER_GITHUB_WORK_ITEMS_STATUS_MAPPING_PATH",
		localStatusMappingPath,
	)
	cfg.WorkerGithubWorkItemsInvestmentConfigPath = envOrDefault(
		lookup,
		"WORKER_GITHUB_WORK_ITEMS_INVESTMENT_CONFIG_PATH",
		"",
	)
	// CHAOS-4291: same reasoning as the two work-items paths above -- the
	// native complexity executor needs this artifact wherever the worker
	// image runs, not just under an opt-in preset.
	cfg.WorkerRemainingComplexityConfigPath = envOrDefault(
		lookup,
		"WORKER_REMAINING_COMPLEXITY_CONFIG_PATH",
		localComplexityConfigPath,
	)
	// 1 MiB..2 GiB: below 1 MiB would cap out ordinary report artifacts, above
	// 2 GiB risks the whole-body io.ReadAll buffering a multi-gigabyte
	// download in memory per CHAOS-4264's whole-partition-in-memory rule.
	cfg.WorkerGithubTestsMaxArtifactBytes, err = boundedIntEnv(
		lookup,
		"WORKER_GITHUB_TESTS_MAX_ARTIFACT_BYTES",
		defaultGithubTestsMaxArtifactBytes,
		1<<20,
		2<<30,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.HealthCheckTimeout, err = durationEnv(
		lookup,
		"DEV_HEALTH_HEALTH_CHECK_TIMEOUT",
		defaultHealthCheckTimout,
		50*time.Millisecond,
		30*time.Second,
	)
	if err != nil {
		return Config{}, err
	}
	// CHAOS-5615: a restored backlog (11,428 available rows observed live)
	// made the hardcoded 2s riverstore default seq-scan+detoast past its
	// budget, aborting go-heavy's preclaim readiness with 13 restarts. The
	// prod workaround was --health-check-timeout=10s; this knob makes that
	// relationship explicit instead of accidental -- QueueTelemetryTimeout is
	// always floored at HealthCheckTimeout, so raising the health-check
	// budget alone still raises the telemetry query's budget with it, and an
	// operator who wants MORE headroom for telemetry specifically than for
	// every other readiness check can set this independently, higher.
	cfg.QueueTelemetryTimeout, err = durationEnv(
		lookup,
		"DEV_HEALTH_QUEUE_TELEMETRY_TIMEOUT",
		defaultQueueTelemetryTimeout,
		50*time.Millisecond,
		maximumQueueTelemetryTimeout,
	)
	if err != nil {
		return Config{}, err
	}
	if cfg.QueueTelemetryTimeout < cfg.HealthCheckTimeout {
		cfg.QueueTelemetryTimeout = cfg.HealthCheckTimeout
	}
	cfg.PreclaimReadinessTimeout, err = durationEnv(
		lookup,
		"DEV_HEALTH_PRECLAIM_READINESS_TIMEOUT",
		defaultPreclaimReadinessTimeout,
		minimumPreclaimReadinessTimeout,
		maximumPreclaimReadinessTimeout,
	)
	if err != nil {
		return Config{}, err
	}
	// A budget shorter than one check attempt could never fit a single
	// retry, so it is floored at HealthCheckTimeout the same way
	// QueueTelemetryTimeout is floored above.
	if cfg.PreclaimReadinessTimeout < cfg.HealthCheckTimeout {
		cfg.PreclaimReadinessTimeout = cfg.HealthCheckTimeout
	}
	cfg.LogLevel, err = logLevelEnv(lookup)
	if err != nil {
		return Config{}, err
	}

	cfg.Profile = spec.Profile
	cfg.Queues, err = queueSelection(spec, lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.WorkerGroup, cfg.WorkerQueueConcurrency, err = workerQueueRuntime(spec, lookup, cfg.Queues)
	if err != nil {
		return Config{}, err
	}

	secretTargets := []struct {
		name   string
		target *secrets.Value
	}{
		{name: "VALKEY_URI", target: &cfg.ValkeyURI},
		{name: "SETTINGS_ENCRYPTION_KEY", target: &cfg.SettingsEncryptionKey},
		{name: "SETTINGS_ENCRYPTION_SALT", target: &cfg.SettingsEncryptionSalt},
		{name: "PAGER_DUTY_CLIENT_ID", target: &cfg.PagerDutyOAuthClientID},
		{name: "PAGER_DUTY_SECRET", target: &cfg.PagerDutyOAuthSecret},
		{name: "STRIPE_SECRET_KEY", target: &cfg.StripeSecretKey},
		{name: "STRIPE_WEBHOOK_SECRET", target: &cfg.StripeWebhookSecret},
		{name: "LICENSE_PRIVATE_KEY", target: &cfg.LicensePrivateKey},
	}
	for _, item := range secretTargets {
		value, _, resolveErr := secrets.Resolve(item.name, lookup)
		if resolveErr != nil {
			return Config{}, resolveErr
		}
		switch item.name {
		case "VALKEY_URI":
			secrets.RegisterDSN(item.name, value.Reveal())
		case "PAGER_DUTY_CLIENT_ID":
		default:
			secrets.Register(item.name, value.Reveal())
		}
		*item.target = value
	}
	// CHAOS-5560: a pre-built URI (POSTGRES_URI/WORKER_DATABASE_URI/
	// COORDINATOR_DATABASE_URI/CLICKHOUSE_URI) requires whoever assembles it
	// (a compose file, a shell script, an operator's own tooling) to
	// correctly URL-encode every credential component -- a `#`/`@`/`/`/`?`
	// in a password silently truncates or corrupts the DSN, and that
	// failure mode was hit repeatedly at the deploy-manifest layer, never
	// here. ResolveDSN below lets each URI be assembled from its own
	// host/port/user/password/db pieces instead, encoded correctly by
	// net/url regardless of their content.
	//
	// "One form wins outright over the other" has two problems: (1)
	// whichever precedence direction is chosen, the LOSING form's value
	// still sits in the environment with no way to tell a deliberate
	// override from a stale leftover, and (2) a component HOST name that
	// happens to match something a deploy manifest already defaults
	// (e.g. POSTGRES_HOST) risks exactly this ambiguity. Fixed at the
	// root: every component key below is a name NOTHING in compose.yml,
	// either overlay, deploy/helm, or the docs sets today (swept before
	// choosing), and ResolveDSN refuses
	// outright -- naming both keys in one message -- if BOTH a HOST var and
	// its DSN's pre-built key (or that key's `_FILE` variant) are set,
	// rather than silently picking one. Neither set keeps today's
	// "%s is required" behavior unchanged.
	dsnBindings := []struct {
		rawKey     string
		spec       ComponentSpec
		target     *secrets.Value
		formTarget *string
		nameTarget *string
	}{
		{rawKey: "POSTGRES_URI", spec: DomainDatabaseSpec, target: &cfg.DomainDatabaseURI, formTarget: &cfg.DomainDatabaseForm, nameTarget: &cfg.DomainDatabaseName},
		{rawKey: "WORKER_DATABASE_URI", spec: QueueDatabaseSpec, target: &cfg.QueueDatabaseURI, formTarget: &cfg.QueueDatabaseForm, nameTarget: &cfg.QueueDatabaseName},
		// COORDINATOR_DATABASE_URI is optional here on purpose: only
		// coordinator binaries require it, and they enforce that themselves
		// through postgres.RuntimeConfig.RequireCoordinator. A domain-only
		// worker must not fail to start merely because this is unset.
		{rawKey: "COORDINATOR_DATABASE_URI", spec: CoordinatorDatabaseSpec, target: &cfg.CoordinatorDatabaseURI, formTarget: &cfg.CoordinatorDatabaseForm, nameTarget: &cfg.CoordinatorDatabaseName},
		// API_DATABASE_URI (CHAOS-6269) is optional here for the identical
		// reason: only the dho api Service requires it, and it must enforce
		// that itself at its own startup, not here -- every other binary's
		// Load() must not fail over a DSN it never opens.
		{rawKey: "API_DATABASE_URI", spec: APIDatabaseSpec, target: &cfg.APIDatabaseURI, formTarget: &cfg.APIDatabaseForm, nameTarget: &cfg.APIDatabaseName},
		{rawKey: "CLICKHOUSE_URI", spec: ClickHouseSpec, target: &cfg.ClickHouseURI, formTarget: &cfg.ClickHouseForm, nameTarget: &cfg.ClickHouseName},
		// API_CLICKHOUSE_URI (CHAOS-6310) is optional here for the identical
		// reason API_DATABASE_URI is: only the dho api Service requires it.
		{rawKey: "API_CLICKHOUSE_URI", spec: APIClickHouseSpec, target: &cfg.APIClickHouseURI, formTarget: &cfg.APIClickHouseForm, nameTarget: &cfg.APIClickHouseName},
	}
	for _, binding := range dsnBindings {
		value, _, resolveErr := ResolveDSN(lookup, binding.rawKey, binding.spec)
		if resolveErr != nil {
			return Config{}, resolveErr
		}
		*binding.target = value
		if !value.Configured() {
			continue
		}
		// Which FORM won is exactly what hostSet decided inside
		// ResolveDSN -- recomputed here the same way (a set, non-empty
		// HostKey), never guessed from the assembled DSN's shape.
		//
		// For the pre-built-URI form, Info reports form="uri" ONLY -- no
		// Name is ever derived by parsing the DSN. A malformed, unescaped
		// URI can still "successfully" parse via net/url with credential
		// material misattributed into Path, and no denylist of
		// "suspicious" characters is a guarantee against a general-
		// purpose URL parser being confused -- the only guarantee is to
		// never parse a URI for telemetry at all. For the component form, the database name was
		// never embedded in an opaque string to begin with: it is the
		// separate, non-secret DBKey env value ComponentDatabaseName reads
		// directly, needing no parsing and carrying none of that risk.
		if host, present := lookup(binding.spec.HostKey); present && host != "" {
			*binding.formTarget = "components"
			*binding.nameTarget = ComponentDatabaseIdentity(binding.spec.Scheme, value)
		} else {
			*binding.formTarget = "uri"
		}
	}
	cfg.OperationalBridgeTimeout, err = durationEnv(
		lookup,
		"WORKER_OPERATIONAL_BRIDGE_TIMEOUT",
		10*time.Second,
		100*time.Millisecond,
		30*time.Second,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.TelemetryEndpoint = envOrDefault(lookup, "TELEMETRY_ENDPOINT", "")
	cfg.TelemetryInstanceID = envOrDefault(lookup, "INSTANCE_ID", "unknown")
	postgresSchemes := dsnclass.PostgresSchemes()
	if err := validateURI("POSTGRES_URI", cfg.DomainDatabaseURI, postgresSchemes...); err != nil {
		return Config{}, err
	}
	if err := validateURI("WORKER_DATABASE_URI", cfg.QueueDatabaseURI, postgresSchemes...); err != nil {
		return Config{}, err
	}
	if err := validateURI("COORDINATOR_DATABASE_URI", cfg.CoordinatorDatabaseURI, postgresSchemes...); err != nil {
		return Config{}, err
	}
	if err := validateURI("API_DATABASE_URI", cfg.APIDatabaseURI, postgresSchemes...); err != nil {
		return Config{}, err
	}
	if err := validateClickHouseServiceURI("CLICKHOUSE_URI", cfg.ClickHouseURI); err != nil {
		return Config{}, err
	}
	if err := validateClickHouseServiceURI("API_CLICKHOUSE_URI", cfg.APIClickHouseURI); err != nil {
		return Config{}, err
	}
	for _, key := range clickHouseServiceKeys {
		dsn := cfg.clickHouseDSN(key)
		if clickHouseHTTPScheme(dsn) != "" {
			cfg.NonNativeClickHouseKeys = append(cfg.NonNativeClickHouseKeys, key)
		}
		if dsn.Configured() {
			if parsed, ok := parseClickHouseDSN(dsn.Reveal()); ok {
				if cause := clickHouseHostProblem(parsed); cause != "" {
					cfg.ClickHouseHostProblems = append(cfg.ClickHouseHostProblems, ClickHouseHostProblem{Key: key, Cause: cause})
				}
			}
		}
	}
	if err := validateURI("VALKEY_URI", cfg.ValkeyURI, "redis", "rediss", "unix"); err != nil {
		return Config{}, err
	}

	cfg.QueueDatabaseMode, err = queueControlModeEnv(lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.CoordinatorDatabaseMode, err = coordinatorDatabaseModeEnv(lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.RiverDatabaseSchema = envOrDefault(lookup, "RIVER_DATABASE_SCHEMA", defaultRiverDatabaseSchema)
	if err := validateIdentifier("RIVER_DATABASE_SCHEMA", cfg.RiverDatabaseSchema); err != nil {
		return Config{}, err
	}
	cfg.DomainDatabaseRole = envOrDefault(lookup, "RIVER_DOMAIN_DATABASE_ROLE", defaultDomainDatabaseRole)
	if err := validateIdentifier("RIVER_DOMAIN_DATABASE_ROLE", cfg.DomainDatabaseRole); err != nil {
		return Config{}, err
	}
	cfg.QueueDatabaseRole = envOrDefault(lookup, "RIVER_QUEUE_DATABASE_ROLE", defaultQueueDatabaseRole)
	if err := validateIdentifier("RIVER_QUEUE_DATABASE_ROLE", cfg.QueueDatabaseRole); err != nil {
		return Config{}, err
	}
	if cfg.DomainDatabaseRole == cfg.QueueDatabaseRole {
		return Config{}, fmt.Errorf("RIVER_DOMAIN_DATABASE_ROLE and RIVER_QUEUE_DATABASE_ROLE must be distinct")
	}
	cfg.CoordinatorDatabaseRole = envOrDefault(
		lookup, "RIVER_COORDINATOR_DATABASE_ROLE", defaultCoordinatorDatabaseRole,
	)
	if err := validateIdentifier("RIVER_COORDINATOR_DATABASE_ROLE", cfg.CoordinatorDatabaseRole); err != nil {
		return Config{}, err
	}
	// Checked unconditionally, even for domain-only processes: the three role
	// names are a deployment-wide invariant, and a collision configured on a
	// worker that never opens a coordinator pool is still a misconfiguration
	// that would be silently inherited by the next process to opt in.
	if cfg.CoordinatorDatabaseRole == cfg.DomainDatabaseRole ||
		cfg.CoordinatorDatabaseRole == cfg.QueueDatabaseRole {
		return Config{}, fmt.Errorf(
			"RIVER_COORDINATOR_DATABASE_ROLE must be distinct from " +
				"RIVER_DOMAIN_DATABASE_ROLE and RIVER_QUEUE_DATABASE_ROLE",
		)
	}
	_, apiDatabaseRoleExplicit := lookup("API_DATABASE_ROLE")
	cfg.APIDatabaseRole = envOrDefault(lookup, "API_DATABASE_ROLE", defaultAPIDatabaseRole)
	if err := validateIdentifier("API_DATABASE_ROLE", cfg.APIDatabaseRole); err != nil {
		return Config{}, err
	}
	// UNLIKE the three River roles above, the api role is not a
	// deployment-wide invariant yet: provision_river_roles.sql's api_role
	// block is OPTIONAL (CHAOS-6269), so most deployments today never
	// provision `devhealth_api` at all, and every process's Load() still
	// defaults cfg.APIDatabaseRole to that name whether or not anything
	// about the api Service is configured. Checking the collision
	// unconditionally (the way the three River roles correctly do, since
	// THEY are always provisioned) would refuse startup for a domain/
	// queue/coordinator role that happens to already be named
	// "devhealth_api" on a deployment that has not touched the api
	// Service in any way -- a review round reproduced exactly this
	// against dev-health-worker. Only enforce the check when the api
	// role is actually in play: the operator named it explicitly, or the
	// api connection itself is configured.
	if (apiDatabaseRoleExplicit || cfg.APIDatabaseURI.Configured()) && (cfg.APIDatabaseRole == cfg.DomainDatabaseRole ||
		cfg.APIDatabaseRole == cfg.QueueDatabaseRole ||
		cfg.APIDatabaseRole == cfg.CoordinatorDatabaseRole) {
		return Config{}, fmt.Errorf(
			"API_DATABASE_ROLE must be distinct from RIVER_DOMAIN_DATABASE_ROLE, " +
				"RIVER_QUEUE_DATABASE_ROLE, and RIVER_COORDINATOR_DATABASE_ROLE",
		)
	}
	cfg.DomainTransactionPooler, err = boolEnv(lookup, "PGBOUNCER_TRANSACTION_MODE", false)
	if err != nil {
		return Config{}, err
	}
	domainMaxConns, err := boundedIntEnv(
		lookup,
		"WORKER_DOMAIN_DATABASE_MAX_CONNS",
		defaultDomainMaxConns,
		1,
		16,
	)
	if err != nil {
		return Config{}, err
	}
	queueMaxConns, err := boundedIntEnv(
		lookup,
		"WORKER_DATABASE_MAX_CONNS",
		defaultQueueMaxConns,
		1,
		4,
	)
	if err != nil {
		return Config{}, err
	}
	// 1..4 mirrors deploymentcontract's CoordinatorMaxConnections bound: the
	// coordinator connection is direct and server-counted, so it shares the
	// queue-control ceiling rather than the PgBouncer-pooled domain ceiling.
	coordinatorMaxConns, err := boundedIntEnv(
		lookup,
		"WORKER_COORDINATOR_DATABASE_MAX_CONNS",
		defaultCoordinatorMaxConns,
		1,
		4,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.DomainDatabaseMaxConns = int32(domainMaxConns)
	cfg.QueueDatabaseMaxConns = int32(queueMaxConns)
	cfg.CoordinatorDatabaseMaxConns = int32(coordinatorMaxConns)

	cfg.CompletedJobRetention, err = durationEnv(
		lookup,
		"RIVER_COMPLETED_JOB_RETENTION",
		DefaultCompletedJobRetention,
		24*time.Hour,
		365*24*time.Hour,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.CancelledJobRetention, err = durationEnv(
		lookup,
		"RIVER_CANCELLED_JOB_RETENTION",
		DefaultCancelledJobRetention,
		24*time.Hour,
		365*24*time.Hour,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.DiscardedJobRetention, err = durationEnv(
		lookup,
		"RIVER_DISCARDED_JOB_RETENTION",
		DefaultDiscardedJobRetention,
		24*time.Hour,
		365*24*time.Hour,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.RiverJobCleanerTimeout, err = durationEnv(
		lookup,
		"RIVER_JOB_CLEANER_TIMEOUT",
		DefaultRiverJobCleanerTimeout,
		5*time.Second,
		5*time.Minute,
	)
	if err != nil {
		return Config{}, err
	}
	// Reconciler-only (CHAOS-4092), gated on cfg.Service rather than parsed
	// unconditionally: durationEnv VALIDATES and can fail Load, unlike (say)
	// UnreclaimableSweepMode's bare envOrDefault. Every Go service reads its
	// configuration from the same shared environment/compose base (see
	// deploy/docker-compose/compose.go-workers.yml (deleted, CHAOS-6950)'s go-worker-env-base), so
	// an unconditional parse here would let a malformed
	// SYNC_OBSERVATION_TIMEOUT meant only for the reconciler fail startup for
	// the scheduler and every worker group too. Bounds match syncreconciler's
	// own minObservationTimeout/maxObservationTimeout; LoopConfig.validate
	// re-checks them, so this is belt-and-suspenders against the two
	// constant sets drifting, not the only enforcement.
	if cfg.Service == "dev-health-reconciler" {
		// Captured directly from lookup, ahead of durationEnv, because
		// durationEnv's contract is "return the fallback when unset" -- it
		// deliberately does not distinguish an absent variable from one set
		// to the empty string, and by design returns the identical value
		// either way an operator could reach by choice or by doing nothing.
		// SyncObservationTimeoutExplicit exists specifically so a caller does not
		// have to guess which happened from the value alone (CHAOS-4239).
		cfg.SyncObservationTimeoutExplicit = settingConfigured(lookup, "SYNC_OBSERVATION_TIMEOUT")
		cfg.SyncObservationTimeout, err = durationEnv(
			lookup,
			"SYNC_OBSERVATION_TIMEOUT",
			defaultSyncObservationTimeout,
			10*time.Millisecond,
			30*time.Second,
		)
		if err != nil {
			return Config{}, err
		}
	} else {
		cfg.SyncObservationTimeout = defaultSyncObservationTimeout
	}
	// Scoped to the api the same way the reconciler's settings are scoped above:
	// the variables live in a shared environment, and no other service may fail
	// startup on a value meant only for the api.
	if cfg.Service == APIServiceName {
		cfg.APIAddress = envOrDefault(lookup, "DEV_HEALTH_API_ADDR", defaultAPIAddress)
		if _, _, splitErr := net.SplitHostPort(cfg.APIAddress); splitErr != nil {
			return Config{}, fmt.Errorf(
				"%s must be a host:port address", settingLabel("DEV_HEALTH_API_ADDR"),
			)
		}
		// Port 0 asks the kernel for a free port, so two ":0" addresses never
		// collide; any other identical pair would fail the second bind.
		if cfg.APIAddress == cfg.HTTPAddress && !strings.HasSuffix(cfg.APIAddress, ":0") {
			return Config{}, fmt.Errorf(
				"%s must differ from %s: the api and operator listeners are separate",
				settingLabel("DEV_HEALTH_API_ADDR"), settingLabel("DEV_HEALTH_HTTP_ADDR"),
			)
		}
		// The billing-edge listener is opt-in: an empty value leaves it off;
		// a set one must be a host:port that does not overlap the api or
		// operator listener (the same port on a shared interface: ":8010"
		// and "127.0.0.1:8010" collide; port 0 never does).
		cfg.APIBillingEdgeAddress = strings.TrimSpace(envOrDefault(lookup, "DEV_HEALTH_API_BILLING_EDGE_ADDR", ""))
		if cfg.APIBillingEdgeAddress != "" {
			if _, _, splitErr := net.SplitHostPort(cfg.APIBillingEdgeAddress); splitErr != nil {
				return Config{}, fmt.Errorf(
					"%s must be a host:port address", settingLabel("DEV_HEALTH_API_BILLING_EDGE_ADDR"),
				)
			}
			for _, other := range []struct{ value, name string }{{cfg.APIAddress, "DEV_HEALTH_API_ADDR"}, {cfg.HTTPAddress, "DEV_HEALTH_HTTP_ADDR"}} {
				if netaddr.ListenAddressesOverlap(cfg.APIBillingEdgeAddress, other.value) {
					return Config{}, fmt.Errorf(
						"%s must differ from %s: each listener has its own address",
						settingLabel("DEV_HEALTH_API_BILLING_EDGE_ADDR"), settingLabel(other.name),
					)
				}
			}
		}
		// The internal listener (CHAOS-7181) is opt-in like the billing edge and
		// may overlap neither the api, operator nor billing-edge listener.
		cfg.APIInternalAddress = strings.TrimSpace(envOrDefault(lookup, "DEV_HEALTH_API_INTERNAL_ADDR", ""))
		if cfg.APIInternalAddress != "" {
			if _, _, splitErr := net.SplitHostPort(cfg.APIInternalAddress); splitErr != nil {
				return Config{}, fmt.Errorf(
					"%s must be a host:port address", settingLabel("DEV_HEALTH_API_INTERNAL_ADDR"),
				)
			}
			for _, other := range []struct{ value, name string }{
				{cfg.APIAddress, "DEV_HEALTH_API_ADDR"}, {cfg.HTTPAddress, "DEV_HEALTH_HTTP_ADDR"},
				{cfg.APIBillingEdgeAddress, "DEV_HEALTH_API_BILLING_EDGE_ADDR"},
			} {
				if other.value != "" && netaddr.ListenAddressesOverlap(cfg.APIInternalAddress, other.value) {
					return Config{}, fmt.Errorf(
						"%s must differ from %s: each listener has its own address",
						settingLabel("DEV_HEALTH_API_INTERNAL_ADDR"), settingLabel(other.name),
					)
				}
			}
		}
		// os.getenv("CORS_ALLOWED_ORIGINS", default): the default only when
		// the variable is absent. A present empty or blank value is an empty
		// allow-list, never the default.
		corsOrigins, present := lookup("CORS_ALLOWED_ORIGINS")
		if !present {
			corsOrigins = defaultCORSAllowedOrigins
		}
		cfg.CORSAllowedOrigins = parseCORSOrigins(corsOrigins)
		cfg.PagerDutyOAuthRedirectURI, _ = lookup("PAGER_DUTY_REDIRECT_URI")
		for _, state := range []struct {
			env   string
			field *secrets.Value
		}{{"SSO_STATE_SECRET", &cfg.SSOStateSecret}, {"GITHUB_APP_STATE_SECRET", &cfg.GitHubAppStateSecret}} {
			value, set, resolveErr := secrets.ResolveSecret(state.env, lookup)
			if resolveErr != nil {
				return Config{}, resolveErr
			}
			if set && len([]rune(value.Reveal())) < minPurposeStateSecretLength {
				return Config{}, fmt.Errorf("%s must be at least %d characters", state.env, minPurposeStateSecretLength)
			}
			*state.field = value
		}
		cfg.LinkTokenSecret, _, err = secrets.ResolveSecret("LINK_TOKEN_SECRET", lookup)
		if err != nil {
			return Config{}, err
		}
		cfg.LinkTokenSecretPrevious, _, err = secrets.ResolveSecret("LINK_TOKEN_SECRET_PREVIOUS", lookup)
		if err != nil {
			return Config{}, err
		}
		if raw, present := lookup("EXPECTED_WORKER_GROUPS"); present {
			groups := []string{}
			for _, group := range strings.Split(raw, ",") {
				if group = strings.TrimSpace(group); group != "" {
					groups = append(groups, group)
				}
			}
			cfg.APIExpectedWorkerGroups = &groups
		}
		cfg.APIBilling = loadBillingConfig(lookup)
		cfg.APIJWTIssuer = presenceOrDefault(lookup, "JWT_ISSUER", defaultJWTIssuer)
		cfg.APIJWTAudience = presenceOrDefault(lookup, "JWT_AUDIENCE", defaultJWTAudience)
	}
	if cfg.Service == QueryAPIServiceName {
		cfg.QueryAPIAddress = envOrDefault(lookup, "QUERY_API_ADDR", defaultQueryAPIAddress)
		if _, _, splitErr := net.SplitHostPort(cfg.QueryAPIAddress); splitErr != nil {
			return Config{}, fmt.Errorf("%s must be a host:port address", settingLabel("QUERY_API_ADDR"))
		}
		cfg.QueryAPIInternalAddress = strings.TrimSpace(envOrDefault(lookup, "QUERY_API_INTERNAL_ADDR", ""))
		if cfg.QueryAPIInternalAddress != "" {
			if _, _, splitErr := net.SplitHostPort(cfg.QueryAPIInternalAddress); splitErr != nil {
				return Config{}, fmt.Errorf("%s must be a host:port address", settingLabel("QUERY_API_INTERNAL_ADDR"))
			}
		}
		// D2953: a malformed peer allowlist is a startup error, same fail-closed
		// shape as every other malformed setting here -- never a partially
		// applied or silently ignored list.
		allowedCIDRs, cidrErr := parseAllowedCIDRs(envOrDefault(lookup, "QUERY_API_INTERNAL_ALLOWED_CIDRS", ""))
		if cidrErr != nil {
			return Config{}, fmt.Errorf("%s: %w", settingLabel("QUERY_API_INTERNAL_ALLOWED_CIDRS"), cidrErr)
		}
		cfg.QueryAPIInternalAllowedCIDRs = allowedCIDRs
		cfg.QueryAPIMCPAddress = strings.TrimSpace(envOrDefault(lookup, "QUERY_API_MCP_ADDR", ""))
		if cfg.QueryAPIMCPAddress != "" {
			if _, _, splitErr := net.SplitHostPort(cfg.QueryAPIMCPAddress); splitErr != nil {
				return Config{}, fmt.Errorf("%s must be a host:port address", settingLabel("QUERY_API_MCP_ADDR"))
			}
		}
		mcpCIDRs, mcpCIDRErr := parseAllowedCIDRs(envOrDefault(lookup, "QUERY_API_MCP_ALLOWED_CIDRS", ""))
		if mcpCIDRErr != nil {
			return Config{}, fmt.Errorf("%s: %w", settingLabel("QUERY_API_MCP_ALLOWED_CIDRS"), mcpCIDRErr)
		}
		cfg.QueryAPIMCPAllowedCIDRs = mcpCIDRs
		// The MCP listener trusts the X-DH-Internal-* headers from whoever can
		// connect, so its peer boundary is its only authentication. The address
		// alone is not enough to start it: it must come with a boundary marker
		// that the deployment sets ONLY where it also renders that boundary
		// (the chart: inside queryApi.mcp.enabled, next to the Service and the
		// NetworkPolicy). An address that arrives any other way -- extraEnv,
		// envFrom, a hand-edited manifest -- has no marker and refuses boot.
		if cfg.QueryAPIMCPAddress != "" {
			switch boundary := strings.TrimSpace(envOrDefault(lookup, "QUERY_API_MCP_BOUNDARY", "")); boundary {
			case "networkpolicy":
			case "allowed-cidrs":
				if len(cfg.QueryAPIMCPAllowedCIDRs) == 0 {
					return Config{}, fmt.Errorf("%s=allowed-cidrs requires %s: the marker says the peer allowlist is the boundary, and it is empty",
						settingLabel("QUERY_API_MCP_BOUNDARY"), settingLabel("QUERY_API_MCP_ALLOWED_CIDRS"))
				}
			default:
				return Config{}, fmt.Errorf("%s is set but %s is %q: refusing to start the MCP listener without its boundary marker (networkpolicy, set by the chart next to the MCP NetworkPolicy, or allowed-cidrs with %s). An address from extraEnv, envFrom or a hand-edited manifest has no boundary",
					settingLabel("QUERY_API_MCP_ADDR"), settingLabel("QUERY_API_MCP_BOUNDARY"), boundary, settingLabel("QUERY_API_MCP_ALLOWED_CIDRS"))
			}
		}
		// The four listeners are separate: an identical pair would fail the
		// second bind (port 0 asks the kernel for a free port each time).
		addresses := map[string]string{
			"DEV_HEALTH_HTTP_ADDR":    cfg.HTTPAddress,
			"QUERY_API_ADDR":          cfg.QueryAPIAddress,
			"QUERY_API_INTERNAL_ADDR": cfg.QueryAPIInternalAddress,
			"QUERY_API_MCP_ADDR":      cfg.QueryAPIMCPAddress,
		}
		for _, pair := range [][2]string{
			{"QUERY_API_ADDR", "DEV_HEALTH_HTTP_ADDR"},
			{"QUERY_API_INTERNAL_ADDR", "DEV_HEALTH_HTTP_ADDR"},
			{"QUERY_API_INTERNAL_ADDR", "QUERY_API_ADDR"},
			{"QUERY_API_MCP_ADDR", "DEV_HEALTH_HTTP_ADDR"},
			{"QUERY_API_MCP_ADDR", "QUERY_API_ADDR"},
			{"QUERY_API_MCP_ADDR", "QUERY_API_INTERNAL_ADDR"},
		} {
			left, right := addresses[pair[0]], addresses[pair[1]]
			if left != "" && left == right && !strings.HasSuffix(left, ":0") {
				return Config{}, fmt.Errorf("%s must differ from %s: the query, internal, MCP and operator listeners are separate",
					settingLabel(pair[0]), settingLabel(pair[1]))
			}
		}
		cfg.Setting = declaredSetting(cfg.Service, lookup)
	}
	cfg.StreamConfiguredReplicas, err = boundedIntEnv(
		lookup,
		"DEV_HEALTH_STREAM_REPLICAS",
		defaultStreamReplicas,
		1,
		8,
	)
	if err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// SafeAttrs is the only supported startup-config logging surface. It includes
// booleans for dependency configuration, never the corresponding DSNs.
func (c Config) SafeAttrs() []slog.Attr {
	attrs := []slog.Attr{
		slog.String("service", c.Service),
		slog.String("http_address", c.HTTPAddress),
		slog.Duration("shutdown_timeout", c.ShutdownTimeout),
		slog.Duration("health_check_timeout", c.HealthCheckTimeout),
		slog.Duration("queue_telemetry_timeout", c.QueueTelemetryTimeout),
		slog.Duration("preclaim_readiness_timeout", c.PreclaimReadinessTimeout),
		slog.String("log_level", c.LogLevel.String()),
		slog.Bool("domain_database_configured", c.DomainDatabaseURI.Configured()),
		slog.Bool("coordinator_database_configured", c.CoordinatorDatabaseURI.Configured()),
		slog.Bool("api_database_configured", c.APIDatabaseURI.Configured()),
		slog.Bool("api_clickhouse_configured", c.APIClickHouseURI.Configured()),
		slog.Bool("queue_database_configured", c.QueueDatabaseURI.Configured()),
		// A successful resolution used
		// to leave only the booleans above observable -- which of the two
		// DSN forms actually won, and which database an operator's config
		// reaches, was invisible at Info, so selecting the wrong (but
		// reachable) database was a silent regression. Neither field is a
		// credential: Form is the literal "uri"/"components"; Name is the
		// identifier segment of the already-assembled DSN.
		slog.String("queue_database_mode", string(c.QueueDatabaseMode)),
		slog.String("coordinator_database_mode", string(c.CoordinatorDatabaseMode)),
		slog.String("river_database_schema", c.RiverDatabaseSchema),
		slog.String("river_domain_database_role", c.DomainDatabaseRole),
		slog.String("river_queue_database_role", c.QueueDatabaseRole),
		slog.String("river_coordinator_database_role", c.CoordinatorDatabaseRole),
		slog.String("api_database_role", c.APIDatabaseRole),
		slog.Bool("domain_transaction_pooler", c.DomainTransactionPooler),
		slog.Int("domain_database_max_connections", int(c.DomainDatabaseMaxConns)),
		slog.Int("queue_database_max_connections", int(c.QueueDatabaseMaxConns)),
		slog.Int("coordinator_database_max_connections", int(c.CoordinatorDatabaseMaxConns)),
		slog.Duration("river_completed_job_retention", c.CompletedJobRetention),
		slog.Duration("river_cancelled_job_retention", c.CancelledJobRetention),
		slog.Duration("river_discarded_job_retention", c.DiscardedJobRetention),
		slog.Duration("river_job_cleaner_timeout", c.RiverJobCleanerTimeout),
		slog.Duration("sync_observation_timeout", c.SyncObservationTimeout),
		slog.Bool("telemetry_endpoint_configured", c.TelemetryEndpoint != ""),
		slog.String("telemetry_instance_id", c.TelemetryInstanceID),
		slog.Int("stream_configured_replicas", c.StreamConfiguredReplicas),
		slog.Bool(
			"worker_github_work_items_status_mapping_path_configured",
			c.WorkerGithubWorkItemsStatusMappingPath != "",
		),
		slog.Bool(
			"worker_github_work_items_investment_config_path_configured",
			c.WorkerGithubWorkItemsInvestmentConfigPath != "",
		),
		slog.Bool(
			"worker_remaining_complexity_config_path_configured",
			c.WorkerRemainingComplexityConfigPath != "",
		),
		slog.Int("worker_github_tests_max_artifact_bytes", c.WorkerGithubTestsMaxArtifactBytes),
		slog.Bool("clickhouse_configured", c.ClickHouseURI.Configured()),
		slog.Bool("valkey_configured", c.ValkeyURI.Configured()),
		slog.Bool("settings_encryption_key_configured", c.SettingsEncryptionKey.Configured()),
		slog.Bool("settings_encryption_salt_configured", c.SettingsEncryptionSalt.Configured()),
		slog.Bool("pagerduty_oauth_client_id_configured", c.PagerDutyOAuthClientID.Configured()),
		slog.Bool("pagerduty_oauth_secret_configured", c.PagerDutyOAuthSecret.Configured()),
		slog.Bool("stripe_api_configured", c.StripeSecretKey.Configured()),
		slog.Bool("stripe_webhook_configured", c.StripeWebhookSecret.Configured()),
		slog.Bool("license_signing_configured", c.LicensePrivateKey.Configured()),
	}
	if c.Profile != "" {
		attrs = append(attrs, slog.String("profile", c.Profile))
	}
	if len(c.Queues) > 0 {
		attrs = append(attrs, slog.String("queues", strings.Join(c.Queues, ",")))
	}
	if c.WorkerGroup != "" {
		attrs = append(attrs,
			slog.String("worker_group", c.WorkerGroup),
			slog.String("queue_workers", formatQueueConcurrency(c.WorkerQueueConcurrency)),
		)
	}
	// Emitted only for a DSN that actually resolved -- an unconfigured
	// DSN already reports "false" above and has no form or database
	// identifier to name.
	for _, observed := range []struct {
		configured bool
		formKey    string
		form       string
		nameKey    string
		name       string
	}{
		{c.DomainDatabaseURI.Configured(), "domain_database_form", c.DomainDatabaseForm, "domain_database_name", c.DomainDatabaseName},
		{c.QueueDatabaseURI.Configured(), "queue_database_form", c.QueueDatabaseForm, "queue_database_name", c.QueueDatabaseName},
		{c.CoordinatorDatabaseURI.Configured(), "coordinator_database_form", c.CoordinatorDatabaseForm, "coordinator_database_name", c.CoordinatorDatabaseName},
		{c.APIDatabaseURI.Configured(), "api_database_form", c.APIDatabaseForm, "api_database_name", c.APIDatabaseName},
		{c.ClickHouseURI.Configured(), "clickhouse_form", c.ClickHouseForm, "clickhouse_name", c.ClickHouseName},
		{c.APIClickHouseURI.Configured(), "api_clickhouse_form", c.APIClickHouseForm, "api_clickhouse_name", c.APIClickHouseName},
	} {
		if !observed.configured {
			continue
		}
		attrs = append(attrs, slog.String(observed.formKey, observed.form))
		// The pre-built-URI form never has a Name -- telemetry never
		// parses a URI, so there is nothing to name -- omit the key
		// entirely rather than emit a misleading empty string that could
		// read as "the database name really is blank".
		if observed.name != "" {
			attrs = append(attrs, slog.String(observed.nameKey, observed.name))
		}
	}
	if c.APIAddress != "" {
		attrs = append(attrs,
			slog.String("api_billing_edge_address", c.APIBillingEdgeAddress),
			slog.String("api_internal_address", c.APIInternalAddress),
			slog.String("api_address", c.APIAddress),
			slog.Int("cors_allowed_origin_count", len(c.CORSAllowedOrigins)),
		)
	}
	return attrs
}
