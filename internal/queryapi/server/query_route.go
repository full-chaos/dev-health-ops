// CHAOS-8702: the per-row switch these comments call PostgresSwitch is gone. Every registered document is served
// (routeswitch.NewCatalogSwitch) and no routing row decides it; where a comment below describes registration as not
// enabling a document, it describes the history before that change.
//
// CHAOS-4367 Wave 1: wires the ONE live route this binary now serves --
// featureFlags -- behind routeswitch.Mux, gated by the internal identity carrier. See
// main.go's package doc for what Wave 0 left empty; this file is what
// Wave 1 adds on top of it.
//
// CHAOS-4368 Wave 2 adds a SECOND operation, reviewEdges, on the same
// /query route and the same routeswitch.Mux + PostgresSwitch pipeline --
// each operation gets its own registered document + digest + Mux
// registration. query-api serves every registered operation (routeswitch.NewCatalogSwitch): no routing row
// decides it.
package server

import (
	"fmt"
	"log"
	"maps"
	"net/http"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/featureflags"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/routeswitch"
)

// digestHex is a thin wrapper over the ONE canonical document-digest
// algorithm (CHAOS-4696): sha256(strings.TrimSpace(text)), hex-encoded,
// now shared code in internal/queryapi/digest so
// cmd/registrydump computes the EXACT SAME digest this
// running process does -- not a second hand-typed copy of a two-line
// function that could silently drift from this one. (The schema-digest
// half -- digest.Schema(schemav1.SDL), computed in buildQueryRoute for
// routeswitch.PostgresSwitch's own routing key -- is a separate concern;
// this function is document digest only.)
func digestHex(document string) string {
	return digest.Document(document)
}

// newQueryHandlerWithEdge builds the /query, proof, proof-write and registry handlers over the edge carrier the caller
// built (buildQueryEdgeAuthenticatorFromEnv), so /buildinfo shares the same one.
func newQueryHandlerWithEdge(chClient featureflags.QueryClient, pgPool *pgxpool.Pool, schemaDigest string, getenv getenvFunc, edgeAuth *policy.Authenticator, edgeStore policy.Store, classSwitches ...routeswitch.Switch) (http.HandlerFunc, http.HandlerFunc, http.HandlerFunc, http.HandlerFunc, error) {
	// digestByOperation is this route's registered-document inventory: operation -> the digest of its current
	// registered text, built once from the registration tables (query_documents.go). Each call gets its own copy.
	if documentRegistryErr != nil {
		return nil, nil, nil, nil, fmt.Errorf("query-api: registered documents: %w", documentRegistryErr)
	}
	digestByOperation := maps.Clone(registeredDigestByOperation)
	// CHAOS-4710 deliverable 3: log the mounted set HERE, where
	// digestByOperation actually lives, rather than handing main.go a
	// hand-typed guess of what this function registers -- see
	// mountedRouteLogMessage's doc comment for why this is not a
	// package-level function main.go can call directly.
	log.Print(mountedRouteLogMessage(digestByOperation))
	// Both are built from THIS map and THIS schemaDigest -- the same two
	// values PostgresSwitch is about to be constructed with -- so neither
	// can describe a registration set this route does not actually have.
	// That is the same by-construction discipline mountedRouteLogMessage
	// above exists to enforce, applied to the two surfaces an operator
	// uses to answer "is anything actually enabled?".
	registryHandler := newRegistryHandler(schemaDigest, digestByOperation)
	// CHAOS-8702: the serving switch reads no routing row -- a registered operation is served
	// (routeswitch/catalog_switch.go). The proof switch below and the class-row switch
	// (newClassRowSwitch) still read rows: a measurement route needs a row and an MCP class root with no
	// row is dark.
	sw := routeswitch.NewCatalogSwitch(digestByOperation)
	routeMux := routeswitch.NewMux(sw)

	// operationByDigest is digestByOperation's reverse index, built once
	// here rather than on every request -- operationForDocument does a
	// single map lookup per request, not a linear scan.
	operationByDigest, err := buildOperationByDigest(digestByOperation, legacyDigestsByOperation)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("query-api: %w", err)
	}

	gqlHandler := newGraphQLServer(&graph.Resolver{ClickHouse: chClient, Postgres: pgPool, ReportWriter: newReportWriter(pgPool, jobContractRoot)})
	for operation := range digestByOperation {
		routeMux.Register(operation, gqlHandler)
	}

	// CHAOS-5425: the SAME pipeline is built a second time for the measurement-only proof route, so a
	// proof exercises the real path. Both handlers share newDocumentDispatchHandler below -- byte-identical
	// ingress, body-size contract, document resolution, bearer/envelope verification and org context. The
	// catalog switch serves every registered operation, as on the serving route: no routing row decides it.
	proofMux := routeswitch.NewMux(routeswitch.NewCatalogSwitch(digestByOperation))
	for operation := range digestByOperation {
		proofMux.Register(operation, gqlHandler)
	}

	// CHAOS-7096: a THIRD instance of the same shared pipeline, over its own
	// Switch, independent of any routing state -- a proof-write operation
	// is by definition one CHAOS-6098 could not yet get a receipt for at its
	// target mode, so gating it on that mode would recreate the exact
	// circularity this route exists to break (routing_enable.go's
	// ErrEnableUnproven). "Off by default" instead lives in the two gates
	// OUTSIDE this Switch: mountProofWriteRoute's posture check (server.go,
	// mirrors mountProofRoute) decides whether this handler is mounted on
	// any listener at all, and orgAllowed decides per-request whether THIS
	// caller may use it (go_api_proof_orgs, empty on every deployment until
	// an operator runs `dho goapi routing proof-org add`). A request
	// reaching proofWriteMux.Dispatch has already passed both.
	proofWriteOperations := make(routeswitch.StaticSwitch, len(digestByOperation))
	for operation := range digestByOperation {
		proofWriteOperations[operation] = true
	}
	proofWriteMux := routeswitch.NewMux(proofWriteOperations)
	for operation := range digestByOperation {
		proofWriteMux.Register(operation, gqlHandler)
	}
	orgAllowed := newProofOrgAllowed(pgPool)

	// CHAOS-7831: the class-row switch is the one the MCP listener uses (same type, same keys, live read); only the serving handler is gated: the
	// proof handlers measure a root BEFORE it is enabled and must keep running on a dark one.
	// buildQueryRoute passes the ONE switch instance it also gives the MCP handler; a caller that passes none (the unit tests) gets one built the same way.
	classSwitch := newClassRowSwitch(pgPool)
	if len(classSwitches) > 0 {
		classSwitch = classSwitches[0]
	}
	classGate := newClassRowGate(classSwitch)
	return newDocumentDispatchHandler(getenv, routeMux, operationByDigest, edgeAuth, edgeStore, "", nil, classGate),
		newDocumentDispatchHandler(getenv, proofMux, operationByDigest, edgeAuth, edgeStore, digest.KindQuery, nil),
		newDocumentDispatchHandler(getenv, proofWriteMux, operationByDigest, edgeAuth, edgeStore, digest.KindMutation, orgAllowed),
		registryHandler, nil
}

// buildOperationByDigest is the reverse index digest -> operation over every accepted text: each operation's
// current digest plus its legacy ones. A digest that maps to two operations is refused (the lookup would be
// ambiguous), and so is a legacy entry for an operation digestByOperation does not register.
func buildOperationByDigest(digestByOperation map[string]string, legacy map[string][]string) (map[string]string, error) {
	out := make(map[string]string, len(digestByOperation))
	for operation, digest := range digestByOperation {
		if other, dup := out[digest]; dup {
			return nil, fmt.Errorf("digest %s is registered for both %q and %q", digest, other, operation)
		}
		out[digest] = operation
	}
	operations := make([]string, 0, len(legacy))
	for operation := range legacy {
		operations = append(operations, operation)
	}
	sort.Strings(operations)
	for _, operation := range operations {
		if _, registered := digestByOperation[operation]; !registered {
			return nil, fmt.Errorf("legacy digests for %q, which is not a registered operation", operation)
		}
		for _, digest := range legacy[operation] {
			if other, dup := out[digest]; dup {
				return nil, fmt.Errorf("legacy digest %s of %q is already registered for %q", digest, operation, other)
			}
			out[digest] = operation
		}
	}
	return out, nil
}
