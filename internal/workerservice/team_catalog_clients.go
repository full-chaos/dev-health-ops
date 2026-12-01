package workerservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
	"github.com/full-chaos/dev-health-ops/internal/syncbudget"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

// resolveTeamCatalogProvider ports the SAME sync_runs-JOIN-integrations
// lookup native_reference_discovery.go's resolveAuthoritativeProvider uses,
// without a provider to fence by -- the post-sync team-autoimport dispatch
// (below) needs to discover which provider a sync run belongs to BEFORE it
// can decide whether a native collector applies; resolveTeamCatalogIntegration
// above requires already knowing it.
func resolveTeamCatalogProvider(ctx context.Context, pool *pgxpool.Pool, orgID, runID string) (string, error) {
	if pool == nil || orgID == "" || runID == "" {
		return "", providersync.ErrInvalidConfiguration
	}
	var provider string
	err := pool.QueryRow(ctx, `
SELECT lower(trim(integrations.provider))
FROM public.sync_runs
JOIN public.integrations ON integrations.id = sync_runs.integration_id
WHERE sync_runs.id = $1::uuid AND sync_runs.org_id = $2 AND integrations.org_id = $2`,
		runID, orgID).Scan(&provider)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", providersync.ErrInvalidConfiguration
	}
	if err != nil {
		return "", err
	}
	return provider, nil
}

// errTeamCatalogUnsupportedProvider means a provider was registered in the
// native collector map without a matching HTTP-client builder below. Fail
// closed rather than hand a collector a nil/wrong client.
var errTeamCatalogUnsupportedProvider = errors.New("team catalog provider has no native HTTP client builder")

// errTeamCatalogCredentialFingerprintMismatch is the distinct, fail-closed
// outcome CHAOS-4431 codex review P1 + team-lead ruling (2026-08-28) require:
// a stamped run's credential_id resolved to DIFFERENT secret content than
// what was witnessed at plan time -- never folded into the generic
// providersync.ErrInvalidConfiguration, so a dashboard/alert can tell "no
// credential at all" apart from "credential content changed mid-run".
var errTeamCatalogCredentialFingerprintMismatch = errors.New("team catalog credential fingerprint mismatch: stamped run auth no longer matches the resolved credential")

// authSourceEnvironment mirrors Python's credentials/fingerprint.py
// AUTH_SOURCE_ENVIRONMENT constant exactly -- the sync_runs.auth_source value
// planner.py:490-523 stamps when Integration.credential_id was NULL at plan
// time (the run authenticates via environment-provided credentials, not a
// stored IntegrationCredential row).
const authSourceEnvironment = "environment"

// errTeamCatalogEnvironmentAuthUnsupported is CHAOS-4431 codex review round
// 3's P1 fix: this Go resolver has no equivalent of sync_bootstrap.py's
// _resolve_env_credentials, so an environment-stamped run fails closed here
// with a distinct, honest error instead of silently falling through to a
// mutable or empty credential_id. Verified safe against live prod traffic
// (team-lead, 2026-08-28: 0 environment-stamped sync_runs in the last 30
// days, 0 NULL-credential integrations) -- fail-closed stands rather than
// building env-credential resolution for an unreached case. A bridge
// fallback for this case specifically (so a future environment-stamped run
// degrades to the Python path instead of erroring) is CHAOS-4198's "bridge
// fallback for environment-stamped auth on native team-catalog routes"
// child, not built here -- this error's text states the fact, it does not
// promise behavior this code does not implement.
var errTeamCatalogEnvironmentAuthUnsupported = errors.New("team catalog native resolver: environment-stamped auth is not supported; run fails closed")

// resolveTeamCatalogIntegration ports the exact join
// native_reference_discovery.go's resolveAuthoritativeProvider already uses
// (sync_runs JOIN integrations, fenced by org_id on both sides), extended to
// also return integration_id and credential_id. A sync run is tied to
// exactly ONE integration; an org may have more than one ACTIVE integration
// for the same provider (observed locally for linear, org
// 70d529e0-3c06-4597-8480-794fd02328b6: two active linear integrations), so
// resolving "the" credential for (org, provider) instead of this run's own
// integration would be ambiguous. Pinning credential_id from here means
// CredentialResolver.Resolve below needs no separate disambiguation.
//
// CHAOS-4431 codex review P1: which credential_id -- the run's own FROZEN
// stamp (sync_runs.credential_id, CHAOS-2755) or the live, mutable
// integrations.credential_id -- now follows resolve_run_auth's exact branch
// (sync_bootstrap.py:163-216): a run stamped at plan time (auth_source NOT
// NULL) uses ITS OWN credential_id, so a credential rotated mid-run cannot
// change which account this run's native discovery authenticates against,
// same as the claimed units the rest of this run already dispatched. A NULL
// auth_source (legacy/in-flight-at-deploy run) falls back to the mutable
// integrations.credential_id exactly like Python's own fallback branch.
// Deliberately NOT replicated: _verify_stamped_fingerprint's drift warning/
// strict-raise (a stamped credential's content changing mid-run) -- this
// function fails closed the same way a fingerprint check would if the
// stamped id no longer resolves to a live credential (CredentialResolver.
// Resolve errors), just without the explicit mismatch diagnostic. Noted in
// this PR's RISK-NOTES as a bounded, deliberate scope cut.
// stampedFingerprint is empty whenever resolve_run_auth's
// _verify_stamped_fingerprint would be a no-op: an unstamped run (auth_source
// NULL) or a stamped run that simply never recorded a fingerprint. A
// non-empty return means the caller MUST verify it once the credential is
// decrypted (ResolveClient below) -- resolveTeamCatalogIntegration itself
// never sees decrypted credential content, so it cannot compute the witness.
// resolveTeamCatalogIntegrationID looks up the integration row for a sync
// run, independent of credential resolution. ResolveSelections only ever
// needs the integration id (to read sync_configurations/integrations.config
// for CHAOS-4323 selections and the scope fallback) and must not fail just
// because this run has no resolvable credential -- reference_discovery.py
// resolves credentials (resolve_run_auth, line ~273) and sync_options
// (canonical_sync_config_for_sync_run, line ~329) as two fully independent
// calls, neither gated on the other succeeding, and an environment-stamped
// or as-yet-uncredentialed run must still get a selections/scope answer.
// resolveTeamCatalogIntegration (below) additionally resolves+validates a
// credential id and is for ResolveClient's use only.
func resolveTeamCatalogIntegrationID(ctx context.Context, pool *pgxpool.Pool, orgID, runID, provider string) (string, error) {
	if pool == nil || orgID == "" || runID == "" || provider == "" {
		return "", providersync.ErrInvalidConfiguration
	}
	var integrationID string
	queryErr := pool.QueryRow(ctx, `
SELECT integrations.id::text
FROM public.sync_runs
JOIN public.integrations ON integrations.id = sync_runs.integration_id
WHERE sync_runs.id = $1::uuid AND sync_runs.org_id = $2 AND integrations.org_id = $2
  AND lower(trim(integrations.provider)) = $3`,
		runID, orgID, provider).Scan(&integrationID)
	if errors.Is(queryErr, pgx.ErrNoRows) {
		return "", providersync.ErrInvalidConfiguration
	}
	if queryErr != nil {
		return "", queryErr
	}
	return integrationID, nil
}

func resolveTeamCatalogIntegration(
	ctx context.Context, pool *pgxpool.Pool, orgID, runID, provider string,
) (integrationID, credentialID, stampedFingerprint string, err error) {
	if pool == nil || orgID == "" || runID == "" || provider == "" {
		return "", "", "", providersync.ErrInvalidConfiguration
	}
	var authSource *string
	var stampedCredentialID, liveCredentialID, rawFingerprint string
	queryErr := pool.QueryRow(ctx, `
SELECT integrations.id::text, COALESCE(integrations.credential_id::text, ''),
       sync_runs.auth_source, COALESCE(sync_runs.credential_id::text, ''),
       COALESCE(sync_runs.credential_fingerprint, '')
FROM public.sync_runs
JOIN public.integrations ON integrations.id = sync_runs.integration_id
WHERE sync_runs.id = $1::uuid AND sync_runs.org_id = $2 AND integrations.org_id = $2
  AND lower(trim(integrations.provider)) = $3`,
		runID, orgID, provider).Scan(&integrationID, &liveCredentialID, &authSource, &stampedCredentialID, &rawFingerprint)
	if errors.Is(queryErr, pgx.ErrNoRows) {
		return "", "", "", providersync.ErrInvalidConfiguration
	}
	if queryErr != nil {
		return "", "", "", queryErr
	}
	// CHAOS-4431 codex review round 3, P1: auth_source non-NULL means STAMPED
	// regardless of whether credential_id is also NULL -- sync_bootstrap.py:
	// 184-185's `if auth_source is None:` is the ONLY branch point; a NULL
	// credential_id alongside a non-NULL auth_source is planner.py:490-523's
	// environment-auth stamp (Integration.credential_id was NULL at plan
	// time), not "unstamped". An earlier revision here used
	// `stampedCredentialID != ""` as a second, incorrect gate, which made an
	// environment-stamped run fall through to the mutable-credential branch
	// -- wrong account risk if that mutable value is later set, or a hard
	// failure if it never is.
	if authSource != nil && *authSource == authSourceEnvironment {
		// Go has no environment-credential resolution path (unlike
		// sync_bootstrap.py's _resolve_env_credentials) -- fail closed with a
		// distinct, honest error rather than silently using the wrong
		// credential or crashing on an empty one. Strict callers propagate
		// this (same as any other resolver error); the post-sync bridge
		// already degrades ANY resolver error to a non-fatal zero result.
		return "", "", "", fmt.Errorf("%w: integration=%s", errTeamCatalogEnvironmentAuthUnsupported, integrationID)
	}
	credentialID = liveCredentialID
	stamped := authSource != nil
	if stamped {
		credentialID = stampedCredentialID
		stampedFingerprint = rawFingerprint
	}
	if credentialID == "" {
		return "", "", "", providersync.ErrInvalidConfiguration
	}
	return integrationID, credentialID, stampedFingerprint, nil
}

// teamCatalogClientResolver implements syncdispatchruntime.ProviderClientResolver
// for every native team-catalog provider. Adding a provider here is the
// registration seam lane-4434 (GitHub) and lane-4432 (GitLab) use alongside
// their own entry in the Native collector map.
type teamCatalogClientResolver struct {
	pool        *pgxpool.Pool
	credentials providerfoundation.CredentialResolver
	doer        providerfoundation.HTTPDoer
	retry       providerfoundation.RetryPolicy
}

// recordingCredentialRepository keeps the row its inner repository
// returned, so the stamped-run check hashes the exact bytes the credential
// was built from.
type recordingCredentialRepository struct {
	inner    providerfoundation.CredentialRepository
	record   providerfoundation.EncryptedCredential
	resolved bool
}

func (repository *recordingCredentialRepository) ResolveEncrypted(
	ctx context.Context, scope providerfoundation.TenantScope,
) (providerfoundation.EncryptedCredential, error) {
	if repository.inner == nil {
		return providerfoundation.EncryptedCredential{}, providerfoundation.ErrCredentialNotFound
	}
	record, err := repository.inner.ResolveEncrypted(ctx, scope)
	if err == nil {
		repository.record, repository.resolved = record, true
	}
	return record, err
}

// teamCatalogLease is a trivial, ctx-bound LeaseGuard. Reference discovery
// here runs once per sync run with no claimed provider-unit lease behind it
// (CHAOS-4431 ruling) -- the only thing worth asserting before a provider
// call is that the caller's context is still live, which is exactly what
// HTTPClient's existing lease-check call sites need.
type teamCatalogLease struct{}

func (teamCatalogLease) Assert(ctx context.Context) error { return ctx.Err() }

func (resolver teamCatalogClientResolver) ResolveClient(
	ctx context.Context, orgID, runID, provider string,
) (providerfoundation.Credential, *providerfoundation.HTTPClient, string, error) {
	provider = strings.ToLower(strings.TrimSpace(provider))
	integrationID, credentialID, stampedFingerprint, err := resolveTeamCatalogIntegration(ctx, resolver.pool, orgID, runID, provider)
	if err != nil {
		return providerfoundation.Credential{}, nil, "", err
	}
	lease := teamCatalogLease{}
	// The stamped-run check below hashes the very row the credential is
	// built from: the resolver reads through this recorder, never a second
	// read that an edit-and-restore could make disagree with it.
	recorder := &recordingCredentialRepository{inner: resolver.credentials.Repository}
	credentials := resolver.credentials
	credentials.Repository = recorder
	// IntegrationID is required: TenantScope.Validate() fails closed
	// ("invalid provider tenant scope") without it -- confirmed via local
	// readback, org 70d529e0, CHAOS-4431.
	credential, err := credentials.Resolve(ctx, lease, providerfoundation.TenantScope{
		OrgID: orgID, Provider: provider, IntegrationID: integrationID, CredentialID: credentialID,
	})
	if err != nil {
		return providerfoundation.Credential{}, nil, "", err
	}
	// CHAOS-4431 codex review P1 (team-lead ruling, 2026-08-28: "not accepted
	// as a cut... it is the whole point of CHAOS-2755"): a stamped run's
	// frozen credential_id resolving to DIFFERENT secret content than what
	// was stamped at plan time -- an in-place secret edit, not a credential_
	// id repoint (that case is what the stamped credential_id itself already
	// defeats) -- must fail closed with its own distinct error, mirroring
	// _verify_stamped_fingerprint's strict branch (sync_bootstrap.py:123-160).
	// Deliberately always strict here (no SYNC_RUN_AUTH_STRICT warn-and-
	// continue escape hatch): this seam has no retry path that re-resolves a
	// fresh credential the way a claimed provider-unit's next attempt does,
	// so silently continuing on a mismatched witness has no later chance to
	// self-correct.
	//
	// The witness is recomputed by syncbudget's fingerprint, the one port of
	// credentials/fingerprint.py credential_fingerprint: over the row's
	// {**config, **decrypted} mapping, exactly as the planner (and the Go
	// materializer) stamped it, and over the same row the resolver built
	// the credential from (the typed Credential cannot reproduce the
	// mapping Python hashed: CHAOS-6689).
	if stampedFingerprint != "" {
		if !recorder.resolved {
			return providerfoundation.Credential{}, nil, "", fmt.Errorf("%w: integration=%s: no credential row was read", errTeamCatalogCredentialFingerprintMismatch, integrationID)
		}
		computed, err := syncbudget.EncryptedCredentialFingerprint(resolver.credentials.Decryptor, recorder.record, integrationID)
		if err != nil {
			return providerfoundation.Credential{}, nil, "", fmt.Errorf("%w: integration=%s: %v", errTeamCatalogCredentialFingerprintMismatch, integrationID, err)
		}
		if computed != stampedFingerprint {
			return providerfoundation.Credential{}, nil, "", fmt.Errorf("%w: integration=%s", errTeamCatalogCredentialFingerprintMismatch, integrationID)
		}
	}
	switch provider {
	case "linear":
		client, err := providerfoundation.NewLinearClient(credential, resolver.doer, resolver.retry, lease)
		return credential, client, integrationID, err
	case "github":
		client, err := providerfoundation.NewGitHubClient(credential, resolver.doer, resolver.retry, lease)
		return credential, client, integrationID, err
	case "gitlab":
		client, err := providerfoundation.NewGitLabClient(credential, resolver.doer, resolver.retry, lease)
		return credential, client, integrationID, err
	case "jira":
		client, err := providerfoundation.NewJiraClient(credential, resolver.doer, resolver.retry, lease)
		return credential, client, integrationID, err
	default:
		return providerfoundation.Credential{}, nil, "", errTeamCatalogUnsupportedProvider
	}
}

// teamCatalogSelectionsResolver implements
// syncdispatchruntime.TeamCatalogSelectionsResolver against CHAOS-4323's
// three independent sync_options flags, read from this run's own
// integration's ROOT sync_configurations row (parent_id IS NULL) -- the same
// row and the same three keys native_post_sync.go:567-577 already reads
// (there, only their OR; here, each flag individually).
type teamCatalogSelectionsResolver struct {
	pool *pgxpool.Pool
}

func (resolver teamCatalogSelectionsResolver) ResolveSelections(
	ctx context.Context, orgID, runID, provider string, strict bool,
) (providersync.TeamCatalogSelections, map[string]any, error) {
	provider = strings.ToLower(strings.TrimSpace(provider))
	integrationID, err := resolveTeamCatalogIntegrationID(ctx, resolver.pool, orgID, runID, provider)
	if err != nil {
		return providersync.TeamCatalogSelections{}, nil, err
	}
	// One round trip for both the CHAOS-4323 selections and the raw
	// sync_options a collector may need beyond the resolved credential
	// (team-lead ruling, 2026-08-28) -- same canonical root row
	// native_post_sync.go:567-577 already reads (there, only the OR of the
	// three flags; here, each flag individually plus the full map).
	// sync_configurations.sync_options is `json`, NOT `jsonb` -- a COALESCE
	// default cast as ::jsonb fails closed with "COALESCE could not convert
	// type jsonb to json" (SQLSTATE 42846; confirmed via local readback,
	// org 70d529e0, CHAOS-4431). The column is also NOT NULL with a
	// '{}'::json default already, so COALESCE is defensive, not load-bearing.
	var syncOptionsJSON []byte
	queryErr := resolver.pool.QueryRow(ctx, `
SELECT COALESCE(sync_options, '{}'::json)
FROM public.sync_configurations
WHERE org_id = $1 AND integration_id = $2::uuid AND parent_id IS NULL
ORDER BY created_at, id
LIMIT 1`, orgID, integrationID).Scan(&syncOptionsJSON)
	if errors.Is(queryErr, pgx.ErrNoRows) {
		// CHAOS-4431 codex review (4432's round, routed here as base owner):
		// no canonical row means sync_options itself carries nothing
		// trustworthy for CHAOS-4323 selections (handled below, strict vs
		// non-strict), but a collector may still need a provider-specific
		// SCOPE value beyond the resolved credential -- GitLab's group_path,
		// GitHub's org ("owner") fallback. reference_discovery.py:329-333
		// falls back to `dict(integration.config or {})` for EXACTLY that
		// reason; its own comment says this is kept ONLY for that fallback,
		// never trusted for auto_import_* category resolution (which is why
		// selections below stay governed purely by strict/non-strict, not by
		// this map's content). Integration.config is stale for selections
		// per chris -- never read auto_import_* out of it.
		fallbackConfig, configErr := resolveIntegrationConfigFallback(ctx, resolver.pool, integrationID)
		if configErr != nil {
			return providersync.TeamCatalogSelections{}, nil, configErr
		}
		if strict {
			// CHAOS-4431 codex review round 2, P2: no canonical
			// sync_configurations row at all is NOT the same case as an
			// existing row with every flag explicitly off. Strict reference
			// discovery must default to UNRESTRICTED here
			// (reference_discovery.py:329-354's sync_options_is_canonical
			// flag + team_autoimport.py:206-237, itself a prior CHAOS-4437
			// codex-review fix) so a legacy/no-config integration keeps
			// importing everything, matching pre-CHAOS-4323 behavior,
			// instead of silently going to "everything off".
			return providersync.TeamCatalogSelections{Teams: true, Projects: true, Members: true}, fallbackConfig, nil
		}
		// Non-strict (post-sync): every flag unconfigured -- the OR-gate at
		// native_post_sync.go:577 treats the identical case as "false" via
		// COALESCE; this mirrors that exactly.
		return providersync.TeamCatalogSelections{}, fallbackConfig, nil
	}
	if queryErr != nil {
		return providersync.TeamCatalogSelections{}, nil, queryErr
	}
	var syncOptions map[string]any
	if err := json.Unmarshal(syncOptionsJSON, &syncOptions); err != nil {
		return providersync.TeamCatalogSelections{}, nil, fmt.Errorf("decode sync_options: %w", err)
	}
	selections := providersync.TeamCatalogSelections{
		Teams:    syncOptionBool(syncOptions, "auto_import_teams"),
		Projects: syncOptionBool(syncOptions, "auto_import_projects"),
		Members:  syncOptionBool(syncOptions, "auto_import_members"),
	}
	return selections, syncOptions, nil
}

// resolveIntegrationConfigFallback reads an integration's own `config`
// column (json, NOT NULL) -- used ONLY when no canonical
// sync_configurations row exists, mirroring reference_discovery.py:329-333's
// `dict(integration.config or {})` fallback. That Python comment is explicit
// that this value is trustworthy ONLY for a provider-specific scope
// fallback (GitHub's "owner", GitLab's group_path) -- never for CHAOS-4323
// category resolution, which is why the selections decision in
// ResolveSelections never reads this map at all.
func resolveIntegrationConfigFallback(ctx context.Context, pool *pgxpool.Pool, integrationID string) (map[string]any, error) {
	var configJSON []byte
	if err := pool.QueryRow(ctx, `
SELECT COALESCE(config, '{}'::json)
FROM public.integrations
WHERE id = $1::uuid`, integrationID).Scan(&configJSON); err != nil {
		return nil, err
	}
	var config map[string]any
	if err := json.Unmarshal(configJSON, &config); err != nil {
		return nil, fmt.Errorf("decode integration config fallback: %w", err)
	}
	return config, nil
}

// syncOptionBool reads a boolean flag out of a decoded sync_options map,
// matching the SQL COALESCE(sync_options->>'key' = 'true', false) semantics
// this resolver used before moving to a single round trip: an absent key,
// a non-bool value, or a false value are all simply "false".
func syncOptionBool(syncOptions map[string]any, key string) bool {
	value, ok := syncOptions[key].(bool)
	return ok && value
}

// teamAutoimportImportCapableProviders is the fixed set of providers
// Python's team_autoimport.py ever resolved a real populate() for
// (_IMPORTER_MODULES: linear/jira/github/gitlab). jira's own native
// collector closed this set out -- every provider in it is registered in
// nativeTeamCatalogCollectors (internal/workerservice/sync_dispatch.go). A
// provider in THIS set missing from that map is therefore a wiring bug (a
// collector that failed to register), not a legitimate "nothing to import"
// provider, and TeamAutoImport fails loudly instead of silently reporting a
// clean result for it. Any other provider (pagerduty, launchdarkly, and
// anything not listed here) has never had import capability and gets a
// genuine, permanent no-op. Mirrors referenceDiscoveryImportCapableProviders
// in internal/syncdispatchruntime/team_catalog_discovery_executor.go.
var teamAutoimportImportCapableProviders = map[string]bool{
	"linear": true, "jira": true, "github": true, "gitlab": true,
}

// errTeamAutoImportProviderUnavailable signals a wiring bug: a provider this
// codebase knows can write real reference data resolved successfully but has
// no registered native collector. There is no bridge left to fall through to
// -- unlike a genuinely non-import-capable provider (a clean no-op), this
// must fail (and retry through River) so the gap gets noticed and fixed.
var errTeamAutoImportProviderUnavailable = errors.New("team autoimport: import-capable provider has no registered native collector")

// nativeTeamAutoimportDispatcher dispatches post-sync team-catalog import for
// one sync run: it resolves the run's own provider and, when that provider
// has a registered native collector, runs it directly (gated by the org's
// per-category import selections, mirroring Python's non-strict
// run_team_autoimport -- UNLIKE TeamCatalogDiscoveryExecutor, which mirrors
// the selection-blind run_team_autoimport_strict used by the separate
// reference-discovery seam). Every provider that can ever write real
// reference data is native now, so there is no bridge left to fall through
// to for the rest: see TeamAutoImport for what a non-native provider gets
// instead.
type nativeTeamAutoimportDispatcher struct {
	// resolveProvider discovers the sync run's own provider; production
	// wiring sets this to a closure over resolveTeamCatalogProvider + the
	// domain pool, tests inject a fake directly.
	resolveProvider func(ctx context.Context, orgID, runID string) (string, error)
	native          map[string]providersync.TeamCatalogCollector
	clients         syncdispatchruntime.ProviderClientResolver
	selections      syncdispatchruntime.TeamCatalogSelectionsResolver
	// sources is optional: a collector that does not need run-scoped source
	// ids (Linear today) is unaffected by its absence.
	sources syncdispatchruntime.SourceExternalIDsResolver
	// observer is optional: a nil observer records nothing, the same
	// convention every other telemetry hook in this codebase uses.
	observer jobruntime.TeamCatalogObserver
	now      func() time.Time
	// recordDegraded writes the degraded legs of a finished collection into the run's result: the post-sync
	// seam runs AFTER finalize, so the discovery ledger's copy (finalize) cannot reach it (CHAOS-7132).
	// nil records nothing (tests).
	recordDegraded func(ctx context.Context, orgID, runID string, legs []providersync.DegradedLeg) error
}

func (dispatcher *nativeTeamAutoimportDispatcher) nowUTC() time.Time {
	if dispatcher.now != nil {
		return dispatcher.now().UTC()
	}
	return time.Now().UTC()
}

func (dispatcher *nativeTeamAutoimportDispatcher) observeDispatch(provider string, outcome jobruntime.TeamCatalogOutcome) {
	if dispatcher.observer == nil {
		return
	}
	_ = dispatcher.observer.ObserveTeamCatalogDispatch(provider, jobruntime.TeamCatalogEntryPointPostSync, outcome)
}

// warnDropped leaves the cause of an error the non-strict post-sync seam degrades to a counter
// outcome (CHAOS-7132): which stage failed and the error text. The errors on this path name fields
// and classes, never a credential value.
func (dispatcher *nativeTeamAutoimportDispatcher) warnDropped(ctx context.Context, orgID, runID, provider, stage string, err error) {
	slog.Default().WarnContext(ctx, "team_catalog_dispatch_error_dropped",
		"org_id", orgID, "sync_run_id", runID, "provider", provider, "stage", stage, "error", syncdispatchruntime.SanitizeErrorText(err.Error()))
}

const (
	// teamCatalogRateLimitEpisode bounds the snoozes of one post-sync team auto-import job, measured from its
	// CreatedAt: the same 2 h as a provider unit's rate-limit deferrals (jobs/providerunit/rate_limit_defer.go,
	// rateLimitMaxTotalWait). Past it the job ends nonfatal, as before.
	teamCatalogRateLimitEpisode = 2 * time.Hour
	// teamCatalogRateLimitFloor is the shortest snooze: a rate limit without a usable RetryAfter waits as long as a
	// provider unit does (rateLimitDefaultDelay, 60 s), so the job does not spin against the limit.
	teamCatalogRateLimitFloor = 60 * time.Second
)

// teamCatalogRateLimitSnooze is how long to snooze a post-sync team auto-import whose collection failed with a
// classified rate_limited provider answer: max(RetryAfter, the floor), never past the end of the job's episode.
// false (keep the nonfatal answer) for any other error, a job with no CreatedAt, or at or past the episode end.
func teamCatalogRateLimitSnooze(err error, jobCreatedAt, now time.Time) (time.Duration, bool) {
	var providerErr *providerfoundation.ProviderError
	if jobCreatedAt.IsZero() || !errors.As(err, &providerErr) || providerErr.Class != providerfoundation.ErrorRateLimited {
		return 0, false
	}
	left := jobCreatedAt.Add(teamCatalogRateLimitEpisode).Sub(now)
	if left <= 0 {
		return 0, false
	}
	return min(max(providerErr.RetryAfter, teamCatalogRateLimitFloor), left), true
}

func (dispatcher *nativeTeamAutoimportDispatcher) TeamAutoImport(
	ctx context.Context, reference syncdispatchruntime.DomainReference,
) error {
	if dispatcher == nil || dispatcher.resolveProvider == nil {
		return syncdispatchruntime.ErrInvalidBridge
	}
	orgID, runID := reference.OrganizationID, reference.SyncRunID
	provider, err := dispatcher.resolveProvider(ctx, orgID, runID)
	if err != nil {
		// There is no bridge left to fall through to: a provider-resolution
		// failure must fail (and retry through River's lease/backoff
		// machinery), never silently no-op.
		return err
	}
	collector, native := dispatcher.native[provider]
	if !native {
		if teamAutoimportImportCapableProviders[provider] {
			// A provider this codebase knows CAN write real reference data
			// has no registered collector -- a wiring bug (a collector
			// missing from production registration), never a legitimate
			// "nothing to import" case. Fail loudly instead of silently
			// dropping the import.
			return errTeamAutoImportProviderUnavailable
		}
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeNotImportCapable)
		return nil
	}
	// A wiring bug, like the missing collector above: fail loud, never degrade.
	if err := providersync.RequireCarried(collector); err != nil {
		return err
	}
	// Non-strict: mirrors Python's run_team_autoimport, which catches every
	// populator exception -- including auth/config resolution failures, not
	// only the populate call itself -- and returns a zero summary rather
	// than failing the job. EVERY error from this point on (selections,
	// credential/client, source ids, or the collection call itself) must
	// degrade the same way, or a resolver blip still causes a retry storm
	// exactly like an un-degraded collector error would. The strict
	// reference-discovery seam (TeamCatalogDiscoveryExecutor) has no such
	// decorator and keeps propagating every one of these.
	selections, syncOptions, selectionsErr := dispatcher.selections.ResolveSelections(ctx, orgID, runID, provider, false)
	if selectionsErr != nil {
		dispatcher.warnDropped(ctx, orgID, runID, provider, "selections", selectionsErr)
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeNativeFailedNonfatal)
		return nil
	}
	if !selections.Any() {
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeSkipped)
		return nil
	}
	credential, client, integrationID, clientErr := dispatcher.clients.ResolveClient(ctx, orgID, runID, provider)
	if clientErr != nil {
		dispatcher.warnDropped(ctx, orgID, runID, provider, "client", clientErr)
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeNativeFailedNonfatal)
		return nil
	}
	var sourceExternalIDs []string
	if dispatcher.sources != nil {
		var sourcesErr error
		sourceExternalIDs, sourcesErr = dispatcher.sources.ResolveSourceExternalIDs(ctx, orgID, runID)
		if sourcesErr != nil {
			dispatcher.warnDropped(ctx, orgID, runID, provider, "sources", sourcesErr)
			dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeNativeFailedNonfatal)
			return nil
		}
	}
	result, collectErr := collector.CollectTeamCatalog(ctx, providersync.TeamCatalogReference{
		OrgID: orgID, SyncRunID: runID, IntegrationID: integrationID,
		SyncOptions: syncOptions, Strict: false, SourceExternalIDs: sourceExternalIDs,
	}, credential, client, selections, dispatcher.nowUTC())
	// Observed before every return below: the retire is its own step and
	// stands when the walk after it fails or is skipped. Never observed with
	// zero.
	if dispatcher.observer != nil && result.ProjectAsTeamRetired > 0 {
		_ = dispatcher.observer.ObserveTeamCatalogRowsWritten(provider, jobruntime.TeamCatalogTableProjectAsTeamRetired, result.ProjectAsTeamRetired)
	}
	if collectErr != nil {
		// A classified rate limit snoozes the job to read the catalog again, inside the job's episode (CHAOS-14581);
		// every other error keeps the nonfatal answer below.
		if delay, snooze := teamCatalogRateLimitSnooze(collectErr, syncdispatchruntime.JobCreatedAt(ctx), dispatcher.nowUTC()); snooze {
			dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeRateLimitDeferred)
			slog.Default().InfoContext(ctx, "team_catalog_rate_limit_snoozed",
				"org_id", orgID, "sync_run_id", runID, "provider", provider, "delay_ms", delay.Milliseconds())
			return river.JobSnooze(delay)
		}
		// The failure is still visible via the dedicated nonfatal outcome,
		// not silently dropped; the log line carries the cause (CHAOS-7132).
		dispatcher.warnDropped(ctx, orgID, runID, provider, "collect", collectErr)
		outcome := jobruntime.TeamCatalogOutcomeNativeFailedNonfatal
		switch {
		case errors.Is(collectErr, providersync.ErrTeamCatalogTurnLost):
			outcome = jobruntime.TeamCatalogOutcomeTurnLost
		case errors.Is(collectErr, providersync.ErrTeamCatalogTurnNotAcquired):
			outcome = jobruntime.TeamCatalogOutcomeTurnNotAcquired
		}
		dispatcher.observeDispatch(provider, outcome)
		return nil
	}
	if result.Skipped {
		// A collector that made NO writes and is reporting a clean,
		// successful zero result (Python parity for a non-strict walk
		// failure) must record a dedicated skipped outcome, not "native" --
		// a zero-row success must never be silently indistinguishable from
		// a real, healthy zero-row run. TeamCatalogOutcomeCollectorSkipped
		// is distinct from TeamCatalogOutcomeSkipped above, which means
		// "nothing selected, the collector never ran" -- this means the
		// collector WAS called and chose to skip: conflating the two would
		// make dev_health_team_catalog_dispatch_total unable to tell
		// "nothing configured" apart from "this provider's fetch is
		// failing". result.SkipReason (e.g. "group_projects_fetch_failed")
		// is not yet a metric label, but is warn-logged by the collector
		// itself at the point of failure.
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeCollectorSkipped)
		return nil
	}
	if result.RosterPreservationFailed {
		// A collector may choose to continue after its own existing-members
		// pre-read failed rather than hard-failing the whole write (Linear's
		// collector does not -- it always hard-fails instead). This outcome
		// exists so that choice, if any collector ever makes it, is visible
		// in telemetry rather than indistinguishable from a clean run.
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeRosterPreservationFailed)
	} else if len(result.DegradedLegs) > 0 {
		// An additive leg failed in an otherwise successful collection: not a clean "native" (CHAOS-7132).
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeNativeFailedNonfatal)
		if dispatcher.recordDegraded != nil {
			if recordErr := dispatcher.recordDegraded(ctx, orgID, runID, result.DegradedLegs); recordErr != nil {
				dispatcher.warnDropped(ctx, orgID, runID, provider, "record_degraded", recordErr)
			}
		}
	} else {
		dispatcher.observeDispatch(provider, jobruntime.TeamCatalogOutcomeNative)
	}
	if dispatcher.observer != nil {
		for _, row := range []struct {
			table string
			count int
		}{
			{"teams", result.TeamsWritten}, {"members", result.MembersWritten},
			{"team_memberships", result.MembershipsWritten}, {"projects", result.ProjectsWritten},
			{"team_project_ownership", result.OwnershipWritten},
			{"team_repo_ownership", result.RepoOwnershipWritten},
			{"sprints", result.SprintsWritten},
			{"projects_without_key", result.ProjectsWithoutKey},
			{"teams_skipped_policy", result.TeamsSkippedPolicy},
			{"team_memberships_skipped_manual_conflict", result.MembershipsSkippedManualConflict},
			{"teams_staged_for_review", result.TeamsStagedForReview},
			{"team_memberships_staged_for_review", result.MembershipsStagedForReview},
			{"team_drift_changes_superseded", result.DriftChangesSuperseded},
			{"team_project_links_seen", result.ProjectLinksSeen},
			{"team_project_links_skipped_not_project", result.ProjectLinksSkippedNotProject},
			{"team_project_links_skipped_no_native_id", result.ProjectLinksSkippedNoNativeID},
			{"team_project_links_skipped_no_project_key", result.ProjectLinksSkippedNoKey},
			{"team_project_links_skipped_unknown_type", result.ProjectLinksSkippedUnknownType},
		} {
			_ = dispatcher.observer.ObserveTeamCatalogRowsWritten(provider, jobruntime.TeamCatalogTable(row.table), row.count)
		}
	}
	return nil
}

var _ syncdispatchruntime.TeamAutoImporter = &nativeTeamAutoimportDispatcher{}

// teamCatalogSourceResolver implements
// syncdispatchruntime.SourceExternalIDsResolver against the SAME
// sync_run_units-JOIN-integration_sources join
// src/dev_health_ops/workers/reference_discovery.py:281-303 uses to build
// scope["source_external_ids"], including its fail-closed behavior: a run
// whose sync_run_units references a source_id with no resolvable
// integration_sources.external_id is a data-integrity gap, not a
// "just skip it" case, so this returns an error instead of a partial list.
type teamCatalogSourceResolver struct {
	pool *pgxpool.Pool
}

func (resolver teamCatalogSourceResolver) ResolveSourceExternalIDs(
	ctx context.Context, orgID, runID string,
) ([]string, error) {
	if resolver.pool == nil || orgID == "" || runID == "" {
		return nil, providersync.ErrInvalidConfiguration
	}
	rows, err := resolver.pool.Query(ctx, `
SELECT DISTINCT sru.source_id::text, isrc.external_id
FROM public.sync_run_units sru
LEFT JOIN public.integration_sources isrc ON isrc.id = sru.source_id
WHERE sru.sync_run_id = $1::uuid`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	externalIDs := make(map[string]struct{})
	var unresolved []string
	for rows.Next() {
		var sourceID string
		var externalID *string
		if err := rows.Scan(&sourceID, &externalID); err != nil {
			return nil, err
		}
		if externalID == nil || strings.TrimSpace(*externalID) == "" {
			unresolved = append(unresolved, sourceID)
			continue
		}
		externalIDs[strings.TrimSpace(*externalID)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(unresolved) > 0 {
		sort.Strings(unresolved)
		return nil, fmt.Errorf(
			"%w: reference discovery source inventory incomplete: unresolved_source_ids=%v",
			providersync.ErrInvalidConfiguration, unresolved,
		)
	}
	result := make([]string, 0, len(externalIDs))
	for id := range externalIDs {
		result = append(result, id)
	}
	sort.Strings(result)
	return result, nil
}

var _ syncdispatchruntime.SourceExternalIDsResolver = teamCatalogSourceResolver{}

// recordSyncRunDegradedLegs merges the degraded legs into sync_runs.result under "degraded" (the detail
// bounded and sanitized), leaving every other key of the result as it is.
func recordSyncRunDegradedLegs(pool *pgxpool.Pool) func(ctx context.Context, orgID, runID string, legs []providersync.DegradedLeg) error {
	return func(ctx context.Context, orgID, runID string, legs []providersync.DegradedLeg) error {
		payload, err := json.Marshal(syncdispatchruntime.DegradedLegsPayload(legs))
		if err != nil {
			return err
		}
		tag, err := pool.Exec(ctx, `
UPDATE public.sync_runs
SET result = (CASE WHEN jsonb_typeof(result::jsonb) = 'object' THEN result::jsonb ELSE '{}'::jsonb END || jsonb_build_object('degraded', $3::jsonb))::json
WHERE id = $1::uuid AND org_id = $2`, runID, orgID, string(payload))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errors.New("no sync run row to record the degraded legs on")
		}
		return nil
	}
}

// teamCatalogScopeCensus implements providersync.OwnershipScopeCensus: the
// count of the org's other ACTIVE integrations of one provider.
type teamCatalogScopeCensus struct {
	pool *pgxpool.Pool
}

func (census teamCatalogScopeCensus) CountActiveSiblingIntegrations(
	ctx context.Context, orgID, provider, integrationID string,
) (int, error) {
	if census.pool == nil || orgID == "" || provider == "" || integrationID == "" {
		return 0, providersync.ErrInvalidConfiguration
	}
	var siblings int
	if err := census.pool.QueryRow(ctx, `
SELECT count(*)
FROM public.integrations
WHERE integrations.org_id = $1 AND lower(trim(integrations.provider)) = $2
  AND integrations.is_active AND integrations.id <> $3::uuid`,
		orgID, strings.ToLower(strings.TrimSpace(provider)), integrationID).Scan(&siblings); err != nil {
		return 0, err
	}
	return siblings, nil
}
