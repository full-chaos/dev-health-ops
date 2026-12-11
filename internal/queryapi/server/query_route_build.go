package server

import (
	"context"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/chclient"
	"log/slog"
	"net/http"
	"time"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"
	"github.com/jackc/pgx/v5/pgxpool"

	schemav1 "github.com/full-chaos/dev-health-ops/contracts/graphql/v1"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/analytics"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// queryRouteConfig is env-sourced configuration for the live /query
// route. The two data stores are required together -- see
// loadQueryRouteConfig.
//
// There is deliberately no operator-supplied schema-digest field here
// (CHAOS-5013 removed GO_API_SCHEMA_DIGEST and the startup gate that
// verified it): the schema digest routeswitch.PostgresSwitch needs for its
// own routing-state lookups is computed directly from the embedded SDL
// (digest.Schema(schemav1.SDL), see buildQueryRoute) -- a build-time
// constant, not something an operator configures or a process can
// mis-start over.
type queryRouteConfig struct {
	ClickHouseURI       string
	RegistryPostgresURI string
}

// loadQueryRouteConfig reads the /query route's configuration from the
// environment. ok is false when ClickHouse or registry Postgres is unset --
// Wave 0's default ("nothing mounted, only /healthz and /readyz live") is
// preserved for any caller that does not set these, rather than the
// process failing to start.
func loadQueryRouteConfig(getenv getenvFunc) (queryRouteConfig, bool) {
	cfg := queryRouteConfig{
		ClickHouseURI:       getenv("CLICKHOUSE_URI"),
		RegistryPostgresURI: getenv("GO_API_REGISTRY_POSTGRES_URI"),
	}
	if cfg.ClickHouseURI == "" || cfg.RegistryPostgresURI == "" {
		return cfg, false
	}
	return cfg, true
}

// newUnrestrictedReadClickHouseOptions is the ONE place any query-api read
// client gets ClickHouse's own "unrestricted" MaxBytesToRead posture
// (CHAOS-4651/CHAOS-4653, below) -- every read client this service builds
// must start from this, not a hand-rolled dhclickhouse.Options{DSN: dsn}
// literal, because a bare literal's MaxBytesToRead is nil, which
// dev-health-go/clickhouse silently defaults to a 64 MiB per-query ceiling
// (CHAOS-4647's original defect). CHAOS-5610 pulled this out of
// newQueryRouteClickHouseClient below -- /query was the only route that
// applied this fix; investment_explain_route.go's own read client
// (buildInvestmentExplainRoute) built a bare Options{DSN: ...} and hit the
// SAME 64 MiB ceiling in prod (code 307 at 64.46 MiB, `investment/explain
// streaming error: ... iterate work unit investment rows: ClickHouse row
// iteration failed`) -- the earlier row-iteration incident recurring in a
// second route because the fix lived on one call site instead of the
// class. Callers may layer additional, route-specific options (e.g.
// queryRouteMaxResultRows below) onto the returned value; none of them may
// overwrite MaxBytesToRead -- except the MCP caller class
// (applyMCPClickHouseCeilings, CHAOS-7091), whose whole point is a read
// ceiling, and which is served on its own listener to one caller class.
//
//   - MaxBytesToRead: RETIRED (CHAOS-4651, dev-health-go v0.6.1). This was
//     never a capacity-boundable value -- it protects ClickHouse's OWN
//     read volume, which is the engine's resource, governed by its
//     server profile, not a per-client guess. CHAOS-4653 measured that
//     premise live rather than assuming it: querying system.settings
//     directly on BOTH the local dev-health-clickhouse-1 container and
//     prod's fullchaosdev-clickhouse-1 (via `ssh oci`, read-only) shows
//     max_bytes_to_read/max_result_rows/max_rows_to_read/
//     max_execution_time/max_memory_usage/max_concurrent_queries_for_user
//     all at 0 (unrestricted) with changed=0 on BOTH -- so sending
//     unlimited here restores the status quo those two engines already
//     run under; it does not open a new hole. CHAOS-4652 measured the
//     real cost this was gating: an unscoped hotspots scan (repoIds
//     omitted, spec-valid) reads 6,942,432 rows / ~1002 MiB of
//     file_hotspot_daily against real org 70d529e0 data -- confirmed via
//     system.query_log -- because that table's sort key
//     (repo_id, day, file_path) has no org_id predicate to serve
//     org-scoping, so an unscoped read degenerates to a full scan of the
//     retention window; an 8x-headroom 512 MiB ceiling was tried first
//     and also failed, at 513.63 MiB. That is what "no client-side cap"
//     actually has to tolerate -- Python's equivalent queries impose none
//     and have run this way safely for years. dev-health-go @v0.4.0 could
//     not express literal zero: applyOptions' defaultPositiveUint64
//     substituted its positive fallback whenever MaxBytesToRead was <= 0,
//     so deleting the field did NOT remove the cap, it silently reverted
//     to the ORIGINAL 64 MiB bug. v0.6.1 makes MaxBytesToRead a *uint64:
//     nil now means "unset, use the 64 MiB default" and a non-nil pointer
//     to 0 means literal "unrestricted", sent to the driver unchanged
//     (clickhouse/options.go's resolveCeilingUint64). Those are NOT
//     interchangeable -- deleting the field lands on nil, i.e. the 64 MiB
//     default, i.e. CHAOS-4647 again. newUnrestrictedReadClickHouseOptions
//     below therefore returns an explicit pointer to a zero-valued local,
//     never an absent field. See query_route_integration_test.go's
//     tip_config_sends_unrestricted_max_bytes_to_read subtest, which
//     reads system.settings back through this exact constructor and
//     failed RED (observed "67108864", not "0") against a deliberate
//     "just delete the field" version of this function before this fix
//     was written.
func newUnrestrictedReadClickHouseOptions(dsn string) dhclickhouse.Options {
	// The one constructor path (CHAOS-9126, D5879): MaxBytesToRead unrestricted
	// and the shared result-row bound, from package chclient. No route keeps its
	// own MaxResultRows default.
	return chclient.Options(dsn)
}

// queryRouteMaxResultRows overrides dev-health-go/clickhouse's per-request
// safety-net default (Options.MaxResultRows=1,000) for THIS route only --
// unlike MaxBytesToRead above, this protects THIS PROCESS's own memory,
// not ClickHouse, and its value is derived from /query's own workload
// (workgraph.MaxEdgesLimit fan-out); it is intentionally NOT part of
// newUnrestrictedReadClickHouseOptions, so investment/explain and any
// future route each reason about their own row-buffering workload rather
// than inheriting a number derived from a different endpoint's fan-out --
// exactly the CHAOS-4647 mistake (borrowing CHAOS-3848's untouched
// numbers for a different endpoint) this PR exists to stop repeating.
//
// ROOT DEFECT (CHAOS-4647): those two defaults were calibrated by
// CHAOS-3848 for a completely different endpoint -- a 200-row
// pull_requests batch -- and borrowed here, unexamined, for an endpoint
// that legitimately reads whole-org history. That mismatch, not either
// specific number, is what actually broke hotspots and workGraphEdges
// against real org 70d529e0 data (EXECUTED, live-local runner) while
// every unit test, gofmt/vet/build, and prior codex review stayed green
// -- none of those send SQL to a real engine. Both PASS on
// producer-seeded scratch, whose working set sits far below either
// ceiling, and neither failure is malformed SQL or caller error: an
// org-wide hotspots read and a real membership graph are both
// spec-valid per contracts/graphql/v1/schema.graphql.
//
//   - MaxResultRows (queryRouteMaxResultRows below): still PROVISIONAL,
//     successor CHAOS-4654, unchanged by this PR. This
//     IS capacity-boundable in principle -- it protects THIS PROCESS
//     (query-api's own pooled connections, MaxOpenConns=8 by default,
//     and the in-memory row slice every resolver buffers before the
//     HTTP response is written) -- but a capacity derivation needs a
//     declared container memory budget, and query-api has none: no
//     mem_limit/deploy.resources in deploy/go-api/compose-query-api.yml
//     (its only deploy artifact), no k8s/helm manifest at all (checked
//     2026-08-31 -- this service hasn't reached that deploy layer yet).
//     A capacity number derived from an unknown capacity is a workload
//     guess wearing better clothes, so this is NOT that: it is still a
//     WORKLOAD derivation -- 4*workgraph.MaxEdgesLimit (edges.go's
//     already-enforced ceiling on a single workGraphEdges request's
//     filters.limit; 2 endpoints/edge x 2 membership rows/endpoint --
//     see the long comment trail this constant's git blame carries)
//     plus 100,000 rows of headroom -- proven EXECUTED and CONFIRMED
//     against real org 70d529e0 data (live-local runner, 12/12, three
//     times) but NOT proof against a fan-out dimension nobody has yet
//     found, which is exactly how rounds 1 and 2 of this same review
//     each undercounted the round before. CHAOS-4654 makes "give
//     query-api a declared container memory budget" a precondition of
//     actually DEPLOYING this service, not of merging this PR; once
//     that budget exists, re-derive this value from it (rows this
//     process can safely buffer per request, generously above any
//     legitimate result -- real results here are thousands of rows, a
//     capacity bound should land orders of magnitude above that) and
//     delete the workgraph.MaxEdgesLimit dependency below entirely,
//     since a capacity-derived bound needs no fan-out arithmetic at
//     all. INVALIDATED BY: CHAOS-4654 landing a declared memory budget
//     (re-derive from capacity then) OR a THIRD undiscovered fan-out
//     multiplier tripping this value first (see
//     TestCategoryKindCardinalityHasNoNewValue in membership_test.go --
//     it fails loudly the moment a new category_kind value appears,
//     which is the earliest possible signal that this workload
//     derivation's assumptions changed).
const queryRouteMaxResultRows uint = chclient.MaxResultRows // = 500,000 -- PROVISIONAL, workload derivation, successor CHAOS-4654; the SAME bound as every REST client (CHAOS-9126)

// newQueryRouteClickHouseClient is the ONE place this route constructs its
// ClickHouse client -- pulled out of buildQueryRoute so a test can exercise
// the REAL production wiring (these exact options reaching the real
// driver) instead of a hand-copied literal that could silently drift from
// what buildQueryRoute actually does (codex review round 1, P3). Layers
// this route's own MaxResultRows on top of
// newUnrestrictedReadClickHouseOptions's shared MaxBytesToRead posture,
// per that function's doc comment.
func newQueryRouteClickHouseClient(dsn string) (*dhclickhouse.Client, error) {
	return dhclickhouse.NewClickHouseQueryClientWithOptions(newUnrestrictedReadClickHouseOptions(dsn))
}

// buildQueryRoute wires the real featureFlags path from env-sourced
// config: the shared dev-health-go ClickHouse client, a real Postgres
// pool and the edge carrier, then hands them to newQueryHandler. The
// returned cleanup func closes the Postgres pool; call it on shutdown. The
// returned ready func is CHAOS-4512's fix: a live liveness check of the
// dependencies /query actually reads (ClickHouse via chClient.Ping, the
// registry Postgres pool via pgPool.Ping), for main.go's readyzHandler to
// call on every /readyz request -- co-located here, not in main.go,
// because these are the only places this route's live dependency handles
// exist. See readyzHandler's doc comment in main.go for the full contract
// this closes over.
// queryRouteHandlers groups what buildQueryRoute mounts.
//
// A struct rather than a longer positional return list: CHAOS-5425 added
// the third and fourth handlers (/query/proof and /buildinfo), and a
// six-value positional return is exactly where two same-typed
// http.HandlerFunc values get swapped at a call site with nothing to
// catch it -- /query and /query/proof differ ONLY in reachability, so a
// swap would silently make shadow operations reachable to real traffic.
type queryRouteHandlers struct {
	// RegistryPool is the process's ONE registry Postgres pool (the query-api
	// role's own login), owned and closed by buildQueryRoute's cleanup. Build
	// hands it to the edge-token users check (CHAOS-6290) rather than opening a
	// second pool; a caller must not close it.
	RegistryPool *pgxpool.Pool
	// Query is /query: production reachability, canary|primary only.
	Query http.HandlerFunc
	// RunOperation is POST /query/run-operation (CHAOS-7831): the SAME serving pipeline as Query, wrapped so the MCP class rows gate it
	// (markClassGated). Mounted by mountQueryRouteSets on Plane.InternalHandler ONLY; acr's run_operation posts here. /query itself stays
	// ungated: the Python /graphql edge reaches it over the same internal identity carrier.
	RunOperation http.HandlerFunc
	// Proof is the same pipeline over a measurement-only Switch that also
	// admits shadow. Mounted only by mountProofRoute, which refuses in a
	// production posture and without an explicit opt-in.
	Proof http.HandlerFunc
	// ProofWrite is /query/proof-write (CHAOS-7096): the same pipeline,
	// mutation-only, org-allowlist gated. Mounted only by
	// mountProofWriteRoute, and ONLY on Plane.InternalHandler -- never on
	// Plane.Handler, never on the public listener.
	ProofWrite http.HandlerFunc
	// Registry is GET /registry.
	Registry http.HandlerFunc
	// BuildInfo is GET /buildinfo -- which build this process is,
	// authenticated by authenticateBuildInfo.
	BuildInfo http.HandlerFunc
	// MCP is POST /query of the MCP caller class (CHAOS-7085): its own gate,
	// gqlgen server, ClickHouse client and routing rows. Mounted only on
	// Plane.MCPHandler, which only the MCP listener serves.
	MCP http.Handler
	// Probes are /query's live dependency checks, one per dependency class, in the
	// order readinessCheck runs them. dho query-api registers each as its own
	// required readiness check, so the operator /readyz names the failing class
	// (and only that) without a shared body to leak from.
	Probes []ReadinessProbe
}

// ReadinessProbe is one live dependency check of /query. Name is a valid health
// check name and the only thing an unauthenticated /readyz says about a failure.
type ReadinessProbe struct {
	Name  string
	Check func(context.Context) error
}

func buildQueryRoute(getenv getenvFunc, cfg queryRouteConfig) (queryRouteHandlers, func(context.Context) error, func(), error) {
	// CHAOS-5013: the schema digest routeswitch.PostgresSwitch needs for
	// its own routing-state lookups is computed directly from the
	// embedded SDL, not read from an operator-supplied env var and
	// verified against it (that startup gate -- GO_API_SCHEMA_DIGEST,
	// verifySchemaDigest, log.Fatalf-on-mismatch -- is REMOVED: chris's
	// ruling, "you version a schema, but to start something -- no"). This
	// is the same value the removed gate used to verify, computed the
	// same way, just no longer something a missing/wrong env var can
	// prevent this process from starting over.
	schemaDigest := digest.Schema(schemav1.SDL)

	chClient, err := newQueryRouteClickHouseClient(cfg.ClickHouseURI)
	if err != nil {
		return queryRouteHandlers{}, nil, nil, err
	}
	// Eager readiness check, matching internal/workerservice's own
	// documented contract for this exact env var (deploy/go-workers/
	// README.md, "ClickHouse: the Go worker needs the native port, not
	// the HTTP port"): CLICKHOUSE_URI resolves to a DIFFERENT port for a
	// Go process (native wire protocol, :9000 locally) than for a Python
	// process (HTTP, :8123 locally) despite sharing the same env var
	// name across this repo's deployments -- operator-configured per
	// process, not auto-translated here (codex review, 2026-08-28: this
	// route previously mounted successfully even when CLICKHOUSE_URI was
	// the repo-standard HTTP endpoint, then failed every request with a
	// handshake error instead of failing loudly at startup). Ping now so
	// a misconfigured endpoint refuses to start, the same "measurement
	// that did not happen must FAIL, loudly" discipline dev-health-worker
	// already applies to this identical class of mistake.
	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := chClient.Ping(pingCtx); err != nil {
		return queryRouteHandlers{}, nil, nil, fmt.Errorf("query-api: ClickHouse readiness check failed (CLICKHOUSE_URI must be the NATIVE protocol port, not the HTTP port -- see deploy/go-workers/README.md): %w", err)
	}

	pgPool, err := postgresstore.NewTracedPool(context.Background(), cfg.RegistryPostgresURI)
	if err != nil {
		return queryRouteHandlers{}, nil, nil, err
	}
	// A database behind this build is refused before anything else is built; the gate logs its own line. One read at start,
	// the pool stays lazy for requests.
	if err := enforceQueryAPISchemaGate(context.Background(), slog.Default(), pgPool); err != nil {
		pgPool.Close()
		return queryRouteHandlers{}, nil, nil, err
	}

	// One posture check per process: it proves the role in the background from here
	// on, and both the combined check and the per-class probes read its last answer.
	posture, stopPosture := queryAPIPostureCheck(getenv, pgPool)
	// closeRoute stops the posture check (its running execution ends and logs) before the pool it runs on closes.
	closeRoute := func() {
		stopPosture()
		pgPool.Close()
	}
	// CHAOS-7831: ONE class-row switch for the MCP listener and the named-operation route (:8091), so a root's class row is one decision.
	classSwitch := newClassRowSwitch(pgPool)
	// CHAOS-6263 PR (a): /query's edge-access-token carrier, built once
	// here (not per-request) and threaded into every authenticateInternalRequest
	// call /query and /buildinfo make. (nil, nil, nil) when AUTH_ACCESS_TOKEN_ISSUER
	// is unset and /query has no pool -- same opt-out contract as
	// buildEdgeVerifierFromEnv; an error here (the pool without the issuer, or
	// a malformed issuer config) is a required-config failure this function
	// refuses to start behind.
	edgeAuth, edgeStore, err := buildQueryEdgeAuthenticatorFromEnv(getenv, pgPool)
	if err != nil {
		closeRoute()
		return queryRouteHandlers{}, nil, nil, fmt.Errorf("query-api: edge authenticator: %w", err)
	}
	handler, proofHandler, proofWriteHandler, registryHandler, err := newQueryHandlerWithEdge(analytics.PinInvestmentMembershipScope(chClient), pgPool, schemaDigest, getenv, edgeAuth, edgeStore, classSwitch)
	if err != nil {
		closeRoute()
		return queryRouteHandlers{}, nil, nil, err
	}
	// CHAOS-7085/CHAOS-7091: the MCP caller class gets its OWN ClickHouse
	// client (a read-bytes ceiling, not the shared unrestricted setting) and
	// its OWN routing rows (one class row per allowlisted root field).
	mcpClient, err := newMCPClickHouseClient(cfg.ClickHouseURI)
	if err != nil {
		closeRoute()
		return queryRouteHandlers{}, nil, nil, fmt.Errorf("query-api: build the MCP caller-class ClickHouse client: %w", err)
	}
	mcpHandler := newMCPHandler(mcpClient, pgPool, classSwitch, getenv)
	handlers := queryRouteHandlers{
		Query:      handler,
		Proof:      proofHandler,
		ProofWrite: proofWriteHandler,
		Registry:   registryHandler,
		BuildInfo:  newBuildInfoHandler(edgeAuth, edgeStore),
		MCP:        mcpHandler,
		Probes:     readinessProbes(chClient, pgPool, posture),
	}
	// The one registry pool, for Build's edge users check (CHAOS-6290). Set outside the
	// literal above so that literal keeps the shape posture_readiness_test pins.
	handlers.RegistryPool = pgPool
	// Set outside the literal for the same reason (the literal's shape is pinned): the class-gated alias of the serving handler.
	handlers.RunOperation = markClassGated(handler)
	cleanup := closeRoute
	// CHAOS-6803/CHAOS-6804: a deployment that names query-api's role
	// (QUERY_API_DATABASE_ROLE) is not ready until the pool logs in AS that role
	// and the role holds exactly the query-api manifest the migration leg
	// applies (postgres.QueryAPIPosture): the read plane, the saved-report
	// writes, and nothing else. A deployment that names none has not opted in
	// and is checked for nothing extra.
	ready := readinessCheck(chClient, pgPool, posture)
	return handlers, ready, cleanup, nil
}
