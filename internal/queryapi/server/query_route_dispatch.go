package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/99designs/gqlgen/graphql"
	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/gqlerror"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/authctx"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/routeswitch"
)

// withMutationLocation gives an error raised by a mutation field the source
// location of that field, as the Python plane's error carries (line and column
// of the field in the document). Queries keep the answer they have always had:
// no location on a resolver error.
func withMutationLocation(ctx context.Context, presented *gqlerror.Error) *gqlerror.Error {
	if presented == nil || len(presented.Locations) > 0 || !graphql.HasOperationContext(ctx) {
		return presented
	}
	operation := graphql.GetOperationContext(ctx).Operation
	field := graphql.GetFieldContext(ctx)
	if operation == nil || operation.Operation != ast.Mutation || field == nil || field.Field.Field == nil || field.Field.Position == nil {
		return presented
	}
	presented.Locations = []gqlerror.Location{{Line: field.Field.Position.Line, Column: field.Field.Position.Column}}
	return presented
}

// newDocumentDispatchHandler builds the per-request pipeline /query,
// /query/proof AND /query/proof-write (CHAOS-7096) serve: method check, the
// Python edge's body-size contract, registered-document resolution,
// bearer/envelope verification, org context, and dispatch through the
// supplied Mux.
//
// It takes the Mux rather than the Switch so the routes cannot drift
// in anything EXCEPT reachability -- the property a measurement/write route
// exists to vary, and the only one it is allowed to.
//
// requireKind constrains which registered document KIND may execute here,
// by digest.DocumentKind's vocabulary ("" means no constraint -- /query's
// shape, unchanged since before CHAOS-7096). /query/proof passes
// digest.KindQuery: it exists to measure an operation without exposing it to
// real traffic, and a mutation cannot be measured that way -- running it
// would apply a real write, and a two-plane comparison would apply it
// twice. /query/proof-write passes digest.KindMutation, the exact inverse,
// for the opposite reason: it exists ONLY to apply one real, bounded write
// so CHAOS-6098's bootstrap circularity has a receipt to point at, and a
// query document has no business on that door. Checked after the request is
// authenticated and resolved to a registered operation, and before the Mux
// is reached, so no switch state can let the wrong kind through.
//
// orgAllowed, when non-nil, gates the AUTHENTICATED claims' OrgID before the
// Mux is reached (CHAOS-7096's proof-org allowlist). nil for /query and
// /query/proof -- both keep today's behavior byte for byte (their handlers are
// built with a nil check). It must fail CLOSED: an empty
// OrgID or a "cannot decide" answer from the caller is a refusal, never a
// fall-through, because a write door is the one place "the check could not
// run" must never read as "the check passed."
func newDocumentDispatchHandler(getenv getenvFunc, routeMux *routeswitch.Mux, operationByDigest map[string]string, edgeAuth *policy.Authenticator, edgeStore policy.Store, requireKind string, orgAllowed proofOrgCheck, gates ...documentGate) http.HandlerFunc {
	// An AUTH_PROXY_IMPERSONATION that does not parse fails closed (one WARN at Build).
	refuseLegacy, refuseErr := refusesLegacyImpersonation(getenv)
	refuseLegacy = refuseLegacy || refuseErr != nil
	return func(w http.ResponseWriter, r *http.Request) {
		if !isGraphQLEdge(r.Context()) {
			r = bindRequestID(w, r)
		}
		// /graphql (graphql_edge_route.go) runs this same pipeline. Its
		// differences are keyed on a context value only that route sets:
		// GET is a request for a registered query, the identity is checked
		// before the body is parsed, and the refusals the Python edge
		// answered itself keep its status and body.
		edge := isGraphQLEdge(r.Context())
		// Every request line of this route names its document; a refusal before
		// the document is resolved says so (recorded again once it is).
		httpapi.RecordGraphQLDocument(r.Context(), "", "", httpapi.GraphQLDigestNotResolved)
		viaGET := edge && r.Method == http.MethodGet
		if r.Method != http.MethodPost && !viaGET {
			if edge {
				refuseGraphQLEdgeMethod(w)
				return
			}
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// Identity first: /query authenticates before it reads or parses any
		// part of the body, so an anonymous caller gets 401 for every body and
		// learns nothing about body validity (CHAOS-10149). /graphql does the
		// same, below, through its own carrier check.
		var claims authctx.Claims
		if !edge {
			// Authenticate BEFORE the document lookup too, so every carrier
			// outcome (ambiguous, none, malformed, invalid, accepted) is decided
			// before the unregistered-document 404 can answer (CHAOS-6757 r1).
			// Python parity: the edge's GraphQLRouter resolves get_context (401
			// "Authentication required") before it picks an operation.
			if refuseLegacy {
				r = r.WithContext(withLegacyImpersonationRefused(r.Context()))
			}
			authenticated, ok := authenticateInternalRequest(w, r, edgeAuth, edgeStore)
			if !ok {
				return
			}
			claims = authenticated
		}

		var bodyBytes []byte
		if !viaGET {
			// Same body-size contract the Python edge's
			// GraphQLQuerySizeLimitMiddleware enforces for /graphql
			// (security.py's GRAPHQL_MAX_QUERY_BYTES, default 16 KiB) --
			// codex review, 2026-08-28: reading up to 1 MiB unconditionally
			// let a body between the configured limit and 1 MiB through
			// silently, bypassing that existing request-size contract for
			// this canaried operation. LimitReader+1 lets a body of EXACTLY
			// the limit succeed while still detecting one byte over it,
			// without buffering the oversized remainder.
			limit := graphQLMaxQueryBytes(getenv)
			read, readErr := io.ReadAll(io.LimitReader(r.Body, int64(limit)+1))
			_ = r.Body.Close()
			if readErr != nil {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			if len(read) > limit {
				// /graphql's own size refusal ran before this, in
				// graphQLEdgeLimits, outside the security headers.
				http.Error(w, "GraphQL request body exceeds size limit", http.StatusRequestEntityTooLarge)
				return
			}
			bodyBytes = read
		}

		// /graphql checks the identity after its own body-size read (its limit
		// ran earlier, in graphQLEdgeLimits) and before it parses the body.
		if edge {
			authenticated, ok := authenticateGraphQLEdge(w, r)
			if !ok {
				return
			}
			claims = authenticated
		}
		// The bearer the caller authenticated with, on /graphql and /query alike; the header carrier has none.
		var shadowSubject *graph.ShadowSubject
		if token, ok := bearerToken(r.Header.Get("Authorization")); ok {
			subject := graphQLShadowSubject(token)
			shadowSubject = &subject
		}

		var query string
		switch {
		case viaGET:
			text, body, refusal := graphQLEdgeGETDocument(r)
			if refusal != nil {
				refusal(w)
				return
			}
			bodyBytes, query = body, text
		case edge:
			text, refusal := graphQLEdgePOSTDocument(r, bodyBytes)
			if refusal != nil {
				refusal(w)
				return
			}
			query = text
		default:
			// The Python edge reads this body with json.loads, which refuses an
			// integer literal past 4300 digits with a ValueError -- an unhandled
			// exception, the generic 500 -- wherever the literal sits (the
			// variables included, which this decode into {query} would not see).
			var intLimit *pyjson.IntLimitError
			if _, decodeErr := pyjson.Decode(bodyBytes); errors.As(decodeErr, &intLimit) {
				policy.WriteDetail(w, http.StatusInternalServerError, "Internal Server Error", nil)
				return
			}

			var parsed struct {
				Query string `json:"query"`
			}
			if err := json.Unmarshal(bodyBytes, &parsed); err != nil {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			query = parsed.Query
		}

		operation, ok := operationForDocument(query, operationByDigest)
		recordGraphQLDocument(r.Context(), query, operation, ok)
		if !ok {
			// Unregistered document: plan §5's safe default ("unregistered
			// documents ... stay on Python") applied at this router --
			// indistinguishable from an unknown route, exactly like an
			// operation with no Mux registration at all.
			//
			// CHAOS-4696 telemetry: this branch was previously SILENT --
			// exactly the failure mode that hid featureFlags's digest-miss
			// from every real request for as long as this route existed.
			// A digest miss is either a real, un-registered document (the
			// intended safe default) or a registered document whose const
			// has drifted from what a real client sends (the CHAOS-4696
			// defect class); an operator cannot tell those apart without a
			// log line naming the digest that missed. The text itself is never
			// logged (CHAOS-9779): it is caller-supplied and can carry literal
			// values; the digest names the document and its length bounds the
			// readback.
			log.Printf(
				"query-api: unregistered document digest-miss: digest=%s query_bytes=%d",
				digestHex(query), len(query),
			)
			httpapi.RecordNotFoundCause(r.Context(), httpapi.NotFoundUnregisteredDocument)
			if edge {
				refuseGraphQLEdgeUnregistered(w)
				return
			}
			http.NotFound(w, r)
			return
		}

		if viaGET {
			// GraphQL forbids a mutation over GET, and the Python edge never
			// forwarded one (go_api_dispatcher.py "mutation_over_get"):
			// refused here, before any switch or resolver can run it.
			if kind, _ := digest.DocumentKind(query); kind != digest.KindQuery {
				log.Printf("query-api: /graphql refused a GET for a non-query document: operation=%s kind=%q", operation, kind)
				refuseMutationOverGET(w)
				return
			}
		}

		if id, ok := nonHolderOf(r.Context()); ok && !legacyDocumentReads(query) {
			switch session, err := edgeStore.ActiveImpersonation(r.Context(), id); {
			case err != nil:
				log.Printf("query-api: refused a non-query document of a caller without admin.impersonate: reason=%s operation=%s", storeFailureReason("edge_impersonation_lookup_failed", err), operation)
				policy.WriteAuthFailure(w, "", policy.ErrUnavailable)
				return
			case session != nil:
				log.Printf("query-api: refused a non-query document of a caller without admin.impersonate beside its live go-api impersonation row: operation=%s", operation)
				policy.WriteImpersonationRefused(w)
				return
			}
		}

		if requireKind != "" {
			kind, kindErr := digest.DocumentKind(query)
			if kind != requireKind {
				// DocumentKind answers "" for a document whose kind cannot be
				// stated, so that case is refused here too: only a document
				// proven to be the required kind reaches a kind-constrained route.
				log.Printf("query-api: route requiring kind=%q refused a document: operation=%s kind=%q err=%v", requireKind, operation, kind, kindErr)
				http.Error(w, fmt.Sprintf("this route serves %s documents only", requireKind), http.StatusMethodNotAllowed)
				return
			}
		}

		if orgAllowed != nil {
			if claims.Delegated {
				// The write door refuses a delegated session's caller before
				// any resolver, as the operation guard does on every route.
				log.Printf("query-api: proof-write route refused a delegated session: operation=%s", operation)
				http.Error(w, "proof-write refuses an impersonation session", http.StatusForbidden)
				return
			}
			// Fail closed on the empty case too -- see the doc comment above.
			// claims.OrgID is trusted here for the same reason the rest of this
			// pipeline trusts claims: authenticateInternalRequest already
			// verified them, above, before any of this ran.
			allowed := false
			if claims.OrgID != "" {
				var allowErr error
				allowed, allowErr = orgAllowed(r.Context(), claims.OrgID)
				if allowErr != nil {
					log.Printf("query-api: proof-write route refused: operation=%s: the proof-org allowlist could not be read", operation)
					policy.WriteAuthFailure(w, "", policy.ErrUnavailable)
					return
				}
			}
			if !allowed {
				log.Printf("query-api: proof-write route refused: operation=%s org_digest=%s is not on the proof-org allowlist", operation, orgLogDigest(claims.OrgID))
				http.Error(w, "this org is not enabled for proof-write", http.StatusForbidden)
				return
			}
		}

		// The raw body rides along so a resolver can read a JSON variable in the
		// order the client wrote its keys (see graph.WithRequestBody).
		requestCtx := r.Context()
		if shadowSubject != nil {
			requestCtx = graph.WithShadowSubject(requestCtx, *shadowSubject)
		}

		r = r.WithContext(graph.WithRequestBody(authctx.WithClaims(requestCtx, claims), bodyBytes))
		r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		if edge {
			// What the Python edge forwarded: a POST of this JSON body, with
			// Content-Type application/json whatever the client sent.
			r.Method = http.MethodPost
			r.ContentLength = int64(len(bodyBytes))
			r.Header = r.Header.Clone()
			r.Header.Set("Content-Type", "application/json")
		}

		// CHAOS-7831: the class-row gate runs in front of the document rows (class_row_gate.go). The /graphql edge is not gated (its callers are the
		// Python edge's, never acr's identity headers).
		if !edge {
			for _, gate := range gates {
				if gate(w, r, operation, query) {
					return
				}
			}
		}

		// An operation the decision refuses as unavailable answers 503 (CHAOS-10865).
		w, r = withRefusalStatus(w, r)
		if edge {
			routeMux.DispatchOr(operation, w, r, graphQLEdgeNotEnabled(operation))
			return
		}
		routeMux.Dispatch(operation, w, r)
	}
}

// recordGraphQLDocument hands the document's digest (the one the lookup used)
// and registered operation to the access line and the server span. Only the
// digest and the registered name leave here, never the text.
func recordGraphQLDocument(ctx context.Context, query, operation string, registered bool) {
	switch {
	case registered:
		httpapi.RecordGraphQLDocument(ctx, digestHex(query), operation, httpapi.GraphQLDigestRegistered)
	case query == "":
		httpapi.RecordGraphQLDocument(ctx, "", "", httpapi.GraphQLDigestMissingDocument)
	default:
		httpapi.RecordGraphQLDocument(ctx, digestHex(query), "", httpapi.GraphQLDigestUnregistered)
	}
}

// operationForDocument resolves a request's raw query text to a
// registered operation name -- "registered documents only" (plan §7 open
// decision 2), never an AST-shape match. operationByDigest is the reverse
// (digest -> operation) index newQueryHandler builds once from
// digestByOperation, so this is a single O(1) map lookup per request
// regardless of how many operations this route registers, rather than a
// growing chain of per-operation switch cases.
func operationForDocument(query string, operationByDigest map[string]string) (string, bool) {
	operation, ok := operationByDigest[digestHex(query)]
	return operation, ok
}

// defaultGraphQLMaxQueryBytes mirrors security.py's
// DEFAULT_GRAPHQL_MAX_QUERY_BYTES (16 KiB) exactly.
const defaultGraphQLMaxQueryBytes = 16 * 1024

// graphQLMaxQueryBytes mirrors security.py's get_graphql_max_query_bytes:
// same env var name, same fall-back-to-default behavior for an unset or
// unparseable value, same floor of 1 (never zero or negative).
func graphQLMaxQueryBytes(getenv getenvFunc) int {
	raw := getenv("GRAPHQL_MAX_QUERY_BYTES")
	if raw == "" {
		return defaultGraphQLMaxQueryBytes
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return defaultGraphQLMaxQueryBytes
	}
	if value < 1 {
		return 1
	}
	return value
}

// bearerToken mirrors services/auth.py's extract_token_from_header
// exactly: split on ANY whitespace (not just a literal "Bearer " prefix),
// require exactly two fields, and compare the scheme case-INSENSITIVELY
// -- codex review, 2026-08-28: the previous case-sensitive prefix check
// rejected the standards-valid `bearer <token>` scheme Python's edge
// already accepts, a real authentication-behavior divergence for the
// same canaried operation.
func bearerToken(header string) (string, bool) {
	parts := strings.Fields(header)
	if len(parts) != 2 {
		return "", false
	}
	scheme, token := parts[0], parts[1]
	if !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	return token, true
}

// envelopeRequestID reads the caller-supplied correlation id, the same
// header name (internal/auth/httpapi.RequestIDHeader) that package's own
// RequestID middleware uses -- query-api mounts no such middleware today,
// so this is deliberately just a header read, not a generated fallback:
// principal.Verify's CHAOS-5443 rejection log treats a missing id as an
// empty field rather than fabricating one that would look like a real
// correlation id but correlate nothing.
func envelopeRequestID(r *http.Request) string {
	return r.Header.Get("X-Request-Id")
}

// orgLogDigest is a short stable tag for an org id, so a refusal log line
// can be matched across lines without carrying the id itself.
func orgLogDigest(orgID string) string {
	sum := sha256.Sum256([]byte(orgID))
	return hex.EncodeToString(sum[:6])
}
