package server

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// readinessPinger is the narrow surface readinessCheck needs from ClickHouse
// and the Postgres pool (*dhclickhouse.Client and *pgxpool.Pool satisfy it),
// so the composition -- which dependency's failure wins, and that the posture
// check is really part of it -- is testable without a live ClickHouse.
type readinessPinger interface {
	Ping(context.Context) error
}

// readinessCheck returns a func that checks /query's live dependencies --
// ClickHouse and the registry Postgres pool (and the role posture when one
// is named) -- and returns the first error any of them reports.
// This is CHAOS-4512's actual fix: buildQueryRoute above already pings
// ClickHouse ONCE, eagerly, at startup (so a ClickHouse that is down at
// boot refuses to start the process at all -- "measurement that did not
// happen must FAIL, loudly"). That one-shot check says nothing about a
// ClickHouse that goes unreachable LATER, and says nothing about Postgres
// at all: pgxpool.New above is lazy by design (pgx does not dial until a
// query or Ping is issued), so an unreachable or misconfigured
// GO_API_REGISTRY_POSTGRES_URI has never failed startup -- the process
// comes up, the OLD readyzHandler answered 200 unconditionally, and every
// real request then failed against a pool that has never once connected.
// Calling this on every /readyz request (with a bounded timeout applied
// by the caller) is what closes that gap: readiness now reflects the
// CURRENT reachability of both dependencies, not their state at process
// start.
func readinessCheck(chClient readinessPinger, pgPool readinessPinger, posture func(context.Context) error) func(context.Context) error {
	probes := readinessProbes(chClient, pgPool, posture)
	return func(ctx context.Context) error {
		for _, probe := range probes {
			if err := probe.Check(ctx); err != nil {
				return err
			}
		}
		return nil
	}
}

// readinessProbes are the checks readinessCheck runs, one per dependency class and in
// that order (the role-posture one only when the deployment named a query-api role).
func readinessProbes(chClient readinessPinger, pgPool readinessPinger, posture func(context.Context) error) []ReadinessProbe {
	probes := []ReadinessProbe{
		{Name: "query_clickhouse", Check: func(ctx context.Context) error {
			if err := chClient.Ping(ctx); err != nil {
				return &readyzDependencyError{Class: readyzClassClickHouse, Cause: err}
			}
			return nil
		}},
		{Name: "query_postgres", Check: func(ctx context.Context) error {
			if err := pgPool.Ping(ctx); err != nil {
				return &readyzDependencyError{Class: readyzClassPostgres, Cause: err}
			}
			return nil
		}},
	}
	if posture != nil {
		probes = append(probes, ReadinessProbe{Name: "query_role_posture", Check: func(ctx context.Context) error {
			return queryAPIPostureReadiness(ctx, posture)
		}})
	}
	return probes
}

// queryAPIPostureCheck returns the readiness check for query-api's Postgres role
// posture, or nil when the deployment names no query-api role
// (QUERY_API_DATABASE_ROLE unset or blank): such a deployment has not opted in
// and is checked for nothing extra. The second result stops the background
// check; the owner calls it before it closes pgPool.
//
// The whole-catalog posture query takes 1.4-1.9 s on the production catalog
// (CHAOS-6765), longer than the kubelet's 2 s probe timeout, and the readiness
// contract is that a probe answers within its budget from state it already
// holds, never by running a live expensive check. So the check starts proving
// the role in the BACKGROUND at construction (process start, before readiness
// can flip: an unproven role is not ready) and /readyz reads the last answer
// without waiting (CachedPostureCheck.CheckNoWait).
func queryAPIPostureCheck(getenv getenvFunc, pgPool *pgxpool.Pool) (func(context.Context) error, func()) {
	return queryAPIPostureCheckWith(getenv, pgPool, postgresstore.PostureCheckOptions{})
}

// queryAPIPostureCheckWith is queryAPIPostureCheck with the cache's freshness
// tunable. Production passes the zero value (the defaults: a passing answer is
// re-proven every 300 s, CHAOS-6937); a test that must watch a grant change
// reach readiness passes a short TTL, and still runs the production
// composition (role from the environment, River schema, background warm,
// no-wait read).
func queryAPIPostureCheckWith(
	getenv getenvFunc, pgPool *pgxpool.Pool, options postgresstore.PostureCheckOptions,
) (func(context.Context) error, func()) {
	role := strings.TrimSpace(getenv("QUERY_API_DATABASE_ROLE"))
	if role == "" {
		return nil, func() {}
	}
	options.Logger = slog.Default()
	sessions, err := queryAPISessionRead(getenv)
	if err != nil {
		// An unreadable flag or schema must never weaken the proof: not ready.
		return func(context.Context) error { return err }, func() {}
	}
	cached := postgresstore.NewCachedQueryAPIPostureCheckWithSessions(
		pgPool, role, queryAPIRiverSchema(getenv), sessions, options,
	)
	cached.Warm()
	return func(context.Context) error { return cached.CheckNoWait() }, cached.Close
}

// queryAPIPostureReadiness runs the optional posture check and classes its
// failure so /readyz names WHICH dependency failed without echoing the cause.
func queryAPIPostureReadiness(ctx context.Context, posture func(context.Context) error) error {
	if posture == nil {
		return nil
	}
	if err := posture(ctx); err != nil {
		return &readyzDependencyError{Class: readyzClassPosture, Cause: err}
	}
	return nil
}

// The dependency classes readinessCheck can fail on. These are the
// ONLY strings readyzHandler (main.go) is ever allowed to put in a
// /readyz response body for an unhealthy check -- see
// readyzDependencyError's doc comment for why.
const (
	readyzClassClickHouse = "clickhouse"
	readyzClassPostgres   = "postgres"
	// readyzClassPosture: the pool does not log in as the named query-api role,
	// or that role does not hold exactly the query-api manifest (CHAOS-6803,
	// CHAOS-6804). Only checked when QUERY_API_DATABASE_ROLE names a role.
	readyzClassPosture = "postgres_posture"
)

// readyzDependencyError names WHICH of /query's live dependencies
// (ClickHouse, the registry Postgres pool, the role posture) failed a
// readiness check, while keeping the underlying error -- which can carry
// a ClickHouse/Postgres host:port (pgx and clickhouse-go dial errors) --
// separate from that class name.
//
// CHAOS-4724: /readyz is UNAUTHENTICATED. Before this type existed,
// readyzHandler wrote err.Error() straight into the response body, so
// whatever the wrapped dependency error rendered (a Postgres host:port, a
// JWKS file path) reached any unauthenticated caller. Cause is for the
// log line readyzHandler emits on every failure (the operator-diagnosable
// detail); Class is the only part of this error that is safe to also put
// in the response body a caller outside the trust boundary receives.
// Error() still renders the full "<class>: <cause>" text some other
// caller might reasonably want (e.g. a future internal-only diagnostic
// surface) -- it is readyzHandler's choice to use Class alone for the
// body, not a property of this type -- and Unwrap exposes Cause so
// errors.Is/As still see through to it.
type readyzDependencyError struct {
	Class string
	Cause error
}

func (e *readyzDependencyError) Error() string { return e.Class + ": " + e.Cause.Error() }
func (e *readyzDependencyError) Unwrap() error { return e.Cause }

// newQueryHandler wires the routeswitch.Mux + registry-backed
// PostgresSwitch + gqlgen handler pipeline over ALREADY-CONSTRUCTED
// dependencies -- the plan §6 "deploy an empty Go query-api and prove a
// route becomes reachable when, and only when, its individual switch is
// enabled" contract, now with real resolvers behind it (CHAOS-4367 Wave 1
// featureFlags; CHAOS-4368 Wave 2 reviewEdges). Split out from
// buildQueryRoute so a reachability test can wire this exact pipeline
// against a real Postgres testcontainer and a fake ClickHouse client,
// without needing a real ClickHouse or a real CLICKHOUSE_URI to prove the
// SWITCH half of the contract -- see query_route_integration_test.go.
//
// Both operations share the SAME gqlgen handler instance (one schema, one
// executable server -- gqlgen's handler is safe for concurrent reuse
// across requests) but are registered under DISTINCT Mux operation keys,
// both served by the catalog switch.
//
// There is no per-org or partial rollout (CHAOS-6807, CHAOS-8702): a registered operation is served to every
// authenticated org, because Switch.Enabled(operation string) takes no org argument and these operations have no
// Python resolver for an org outside a cohort to fall back to.
// maxUnwrapChainLogBytes bounds the CHAOS-4647 unwrap-chain log line
// (codex review, merge-gate round, P3 ARGUED): the deepest cause is
// frequently a ClickHouse *proto.Exception, whose Message field is
// server-authored text this process does not control -- some ClickHouse
// error classes echo back query/data fragments, so an unbounded join
// could put an arbitrarily large or awkward line into the process log.
// Truncating caps that exposure; it is a size bound, not a redaction
// guarantee -- this log line already carried backend-authored
// diagnostic text before this change and still does, just with a hard
// ceiling on how much.
const maxUnwrapChainLogBytes = 4096

// truncateForLog bounds s to at most max bytes, appending how much was
// cut so a truncated line is visibly truncated rather than looking
// complete. A pure function so the CHAOS-4647 P3 fix has a direct,
// fast unit test instead of only being provable by capturing real log
// output.
func truncateForLog(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + fmt.Sprintf("... [truncated, %d bytes total]", len(s))
}
