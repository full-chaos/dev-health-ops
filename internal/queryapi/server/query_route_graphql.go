package server

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strings"

	gqlhandler "github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// sortedOperationNames returns m's keys sorted -- a deterministic
// ordering for a log line (map iteration order is intentionally
// randomized by the Go runtime, so printing a map's keys directly would
// make the mounted-route log line non-reproducible between restarts).
func sortedOperationNames(m map[string]string) []string {
	names := make([]string, 0, len(m))
	for operation := range m {
		names = append(names, operation)
	}
	sort.Strings(names)
	return names
}

// mountedRouteLogMessage is the CHAOS-4710 deliverable-3 replacement for
// main.go's former hardcoded, stale literal ("featureFlags, reviewEdges,
// cognitiveLoad, complexityTimeseries, hotspots, operatingReview" -- six
// of the twelve operations digestByOperation below actually registers,
// unmaintained since Wave 3). Following CHAOS-4512's precedent explicitly
// ("remove the false claim rather than correcting the list, so it cannot
// go stale again"): newQueryHandler calls this with the SAME
// digestByOperation map it registers against (see the call site below),
// so the printed set is always exactly the registered set, by
// construction -- a thirteenth operation added to that map appears here
// with no separate edit required, and query_route_mounted_log_test.go's
// TestMountedRouteLogMessage_ListsExactlyRegisteredOperations parses the
// actual produced message and asserts its operation set equals the map
// passed in, independent of any hand-typed expectation.
//
// Deliberately a free function taking the map as a parameter, NOT a
// package-level "build the map" function of its own: digestByOperation's
// composite literal below is cmd/registrydump's parse
// target (see that tool's doc comment -- it asserts EXACTLY ONE
// `digestByOperation := map[string]string{...}` assignment exists in
// this file and reads the map from that literal via go/ast, not via
// import). An earlier version of this fix moved the literal itself into
// a separate function returning it, which silently broke registrydump
// (its walk only matches a composite-literal RHS, not a function-call
// RHS) and, with it, every test that cross-checks against registrydump's
// output (test_go_api_operation_catalog.py,
// test_go_api_document_digest.py) -- caught by the ops pre-push gate's
// full unit suite, not by `go build`/`go vet`/`go test ./cmd/query-api/...`,
// none of which import or run registrydump against this file. The map
// literal below is therefore untouched from its pre-CHAOS-4710 shape;
// only the log line next to it is new.
func mountedRouteLogMessage(digestByOperation map[string]string) string {
	return fmt.Sprintf(
		"query-api: /query route mounted (%s)",
		strings.Join(sortedOperationNames(digestByOperation), ", "),
	)
}

// newProofOrgAllowed builds /query/proof-write's org-allowlist check
// (CHAOS-7096) against a real Postgres pool. Named and separated from
// newQueryHandler's body specifically so a test can call it directly with a
// pool forced into an error state (e.g. already closed) and assert the
// closure itself -- not a stand-in -- fails closed: a store error must
// never read as "allowed", and the only way to prove that is to exercise
// this exact function, not a test double standing in for its contract.
func newProofOrgAllowed(pool *pgxpool.Pool) proofOrgCheck {
	return func(ctx context.Context, orgID string) (bool, error) {
		allowed, err := postgresstore.ProofOrgAllowed(ctx, pool, orgID)
		if err != nil {
			// Fail closed, and say so: the read could not decide, which is not
			// the verdict "not on the list". The dispatcher answers go-api's
			// unavailable form for it. Any store error counts, a cancelled or
			// expired context included.
			log.Printf("query-api: proof-write org-allowlist read failed for org_id=%q (refusing): %v", orgID, err)
			return false, fmt.Errorf("%w: %w", policy.ErrUnavailable, err)
		}
		return allowed, nil
	}
}

// proofOrgCheck decides whether an org may use /query/proof-write. A non-nil error means the check could not be
// made: nothing was decided about the org.
type proofOrgCheck func(ctx context.Context, orgID string) (bool, error)

// newGraphQLServer is the gqlgen server every registered operation runs on:
// the executable schema over the resolvers, the null-argument refusal, and the
// error presenter. The venue oracle builds the same server, so what it measures
// is what serves.
func newGraphQLServer(resolver *graph.Resolver) *gqlhandler.Server {
	return newGraphQLServerWithLimits(resolver, graphQLComplexityLimit, graphQLDepthLimit)
}

// newGraphQLServerWithLimits is newGraphQLServer with its two query limits as
// parameters, so a test can drive the real HTTP pipeline against a limit small
// enough for this schema's shallow documents to exceed (no registered document
// nests past graphQLDepthLimit, so the production depth limit cannot be
// exceeded over HTTP).
func newGraphQLServerWithLimits(resolver *graph.Resolver, complexityLimit, depthMax int) *gqlhandler.Server {
	schema := graph.NewExecutableSchema(graph.Config{Resolvers: resolver})
	// CHAOS-7078: gqlhandler.NewDefaultServer's own doc comment says it
	// plainly -- "Deprecated: This was and is just an example ... Not for
	// prod". It turns ON introspection, Automatic Persisted Queries, GET,
	// websocket and multipart transports, with no depth or complexity
	// limit anywhere. Built explicitly instead:
	//   - POST only. This route is never browsed and every existing
	//     identity/envelope check already assumes a POST body; GET,
	//     websocket, multipart and the OPTIONS transport are all simply
	//     absent, not merely disabled.
	//   - no introspection, no APQ. An unregistered document has no
	//     operation name and no go_api_routing_state row can exist for it
	//     -- operationForDocument's digest gate (below) already refuses
	//     it outright; APQ's hash-registration flow would be a second,
	//     weaker path toward the same shape this route exists to keep
	//     closed, and introspection has no legitimate caller on a route
	//     the Python edge alone forwards to.
	//   - a fixed complexity limit and a depth limit (gqlgen ships no
	//     depth limiter of its own), both sized from the real
	//     registered-document set -- see graphql_server_limits.go's doc
	//     comment for the measurement and graphql_server_limits_test.go
	//     for the pin.
	gqlHandler := gqlhandler.New(schema)
	gqlHandler.AddTransport(transport.POST{})
	// Outermost, so refusals by the limits and the org guard are counted too.
	gqlHandler.AroundOperations(recordOperationErrorCount)
	gqlHandler.Use(extension.FixedComplexityLimit(complexityLimit))
	gqlHandler.Use(depthLimit{Max: depthMax})
	gqlHandler.AroundFields(graph.RefuseNullForNonNullArguments)
	useGraphQLGuards(gqlHandler)
	gqlHandler.AroundResponses(recordErrorCount)
	// CHAOS-4647 diagnostic: the process log carries nothing per-request,
	// and gqlgen's default presenter surfaces only err.Error() -- which for
	// a dev-health-go *operationError (clickhouse/client.go) is the fixed
	// string "ClickHouse <operation> failed" with the real driver cause
	// reachable only via Unwrap(). Log the full Unwrap() chain server-side
	// on every resolver error so a live-data failure's actual cause is
	// visible without changing the response the client sees.
	//
	// Bounded (codex review, merge-gate round, P3 ARGUED): the deepest
	// cause here is frequently a ClickHouse *proto.Exception, whose
	// Message field is server-authored text this process does not
	// control -- some ClickHouse error classes echo back query/data
	// fragments, so an unbounded join could put an arbitrarily large or
	// awkward line into the process log. Truncating caps that exposure;
	// it is a size bound, not a redaction guarantee -- this log line was
	// already carrying backend-authored diagnostic text before this
	// change and still does, just with a hard ceiling on how much.
	gqlHandler.SetErrorPresenter(safeGraphQLErrorPresenter("query", nil))
	return gqlHandler
}
