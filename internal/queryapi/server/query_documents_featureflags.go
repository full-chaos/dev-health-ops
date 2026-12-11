package server

// registeredFeatureFlagsDocument is the ONE query document query-api
// recognizes for the featureFlags operation this wave (plan §7 open
// decision 2: "GraphQL eligibility = registered documents only"). A
// request's exact query text must digest-match this canonical document
// before its operation name even reaches the reachability check -- this
// is what closes PostgresSwitch's documented gap #1 ("document identity
// is NOT verified against the live request ... wiring the exact
// registered-document-identity contract end to end is a later wave's
// job, when Mux is actually mounted on a live route") for the one route
// this wave mounts.
//
// Known, deliberate gap (same "name it, don't hide it" convention
// PostgresSwitch's own doc comment uses): this is a hand-registered
// single document, not Wave 0 deliverable 2's actual web-operations
// inventory. A later wave sources the registered-document set from that
// real inventory; Wave 1 does not build that general pipeline.
//
// Document text is byte-for-byte the REAL production query (codex review,
// 2026-08-28, round 3 -- corrected after round 2's wrong conclusion):
// web/src/lib/feature-flags/queries.ts's FEATURE_FLAG_REGISTRY_QUERY names
// its operation "FeatureFlagRegistry", not "FeatureFlags". Round 2 of this
// review raised the same name mismatch citing only the operation inventory
// doc, and was dismissed as a documentation-only ambiguity because Wave 0's
// registry test fixtures use `selected_operation="featureFlags"`internally
// -- that dismissal was wrong for a different reason than the one being
// discussed: `selected_operation` is this code's OWN internal map key
// (Mux.Register / PostgresSwitch.documentDigests), never compared against
// the document text, so it can stay "featureFlags" (matching that existing
// test-fixture precedent) with NO effect on reachability. What actually
// gates reachability is operationForDocument's digest match against this
// constant's literal text -- and that text previously used the WRONG
// operation name, so a real web request's digest would never have matched
// it, 404-ing every real featureFlags query while local tests (which also
// used the wrong name on both sides) stayed green. Copied verbatim from
// the real client source so the digest this route checks is the digest a
// real request actually produces.
//
// CHAOS-4696 correction, 2026-08-31: "copied verbatim from the real
// client source" above was correct but insufficient -- urql never sends
// the web SOURCE text over the wire, and the gap is BIGGER than a
// reflowed argument list. `client.query(...)` (web's graphqlFetch,
// server.ts) hands urql a string; the real exchange chain
// (`[timingExchange, errorExchange, cacheExchange, fetchExchange]`,
// server.ts:61) then does TWO transformations before anything reaches
// the network, not one:
//  1. `cacheExchange` maps every query through `formatDocument`
//     (@urql/core's own `mapTypeNames`), which injects a `__typename`
//     selection into every non-root selection set -- this is NOT
//     optional or cache-implementation-specific, it runs for any client
//     that includes `cacheExchange` before `fetchExchange`, which this
//     repo's server client does.
//  2. `fetchExchange` then calls `stringifyDocument`, which is
//     graphql-js-family `print()` output (@0no-co/graphql.web) and
//     reflows an argument list once it exceeds 80 characters -- this
//     operation's field line is 122 characters in the web source's
//     single-line form.
//
// A digest computed from print() output alone (skipping step 1) still
// disagrees with a real request: verified by capturing an actual request
// off this repo's own unmodified graphqlFetch and finding its digest did
// NOT match a print()-only recomputation, only a
// print(formatDocument(...)) one. Every real featureFlags request 404'd
// and silently fell back to Python, invisibly, because plan §5 defines
// "digest miss" as "stay on Python". The text below is now the WIRE form
// (the web repo's `scripts/graphql-wire-parity.ts` calls @urql/core's
// real `createRequest` + `formatDocument` + `stringifyDocument`, in that
// order -- not a hand-reflowed guess and not a partial reproduction), and
// CI's graphql-wire-parity gate (web repo's `.github/workflows/tests.yml`
// `graphql-wire-parity` job, ops repo's `go.yml` `graphql-wire-parity`
// job) keeps it that way: it fails the moment this text and the web
// repo's pinned urql wire form disagree, for this or any of the other 11
// registered documents. See
// internal/queryapi/server/testdata/wire_capture/featureflags_captured.graphql and
// its README for a byte-for-byte fixture captured off a real HTTP
// request produced by this repo's actual graphqlFetch code path against
// a real local HTTP listener -- not reconstructed from source and not
// produced by invoking urql's printer alone -- and
// query_route_wire_capture_test.go, which asserts this const's digest
// against that captured fixture's digest independently of this file's
// own doc comment claims.
const registeredFeatureFlagsDocument = `query FeatureFlagRegistry($orgId: String!, $provider: String, $project: String, $includeArchived: Boolean, $limit: Int!) {
  featureFlags(
    orgId: $orgId
    provider: $provider
    project: $project
    includeArchived: $includeArchived
    limit: $limit
  ) {
    flags {
      flagId
      flagKey
      provider
      projectKey
      flagType
      createdAt
      archivedAt
      __typename
    }
    totalCount
    degradedReason
    __typename
  }
}`

// registeredFeatureFlagEventsDocument is CHAOS-5523's registered document
// for the featureFlagEvents operation -- the operation featureFlags's own
// Wave 1 canary deliberately deferred (internal/queryapi/server/README.md's former
// "featureFlagEvents -- explicitly out of scope for the Wave 1 canary"
// bullet, removed by this change).
//
// Source const: FEATURE_FLAG_EVENTS_QUERY, web/src/lib/feature-flags/
// queries.ts:19, operation name "FeatureFlagEvents", individual scalar
// arguments (orgId/flagKey/environment/limit) -- same shape as
// featureFlags above, not the single-`$input`-object shape most other
// operations in this file use.
//
// WIRE FORM, not source text -- same CHAOS-4696 discipline
// registeredFeatureFlagsDocument's own doc comment explains at length:
// urql's real exchange chain runs the source query through TWO
// transformations before it leaves the browser (cacheExchange's
// formatDocument, which injects a `__typename` selection into every
// non-root selection set, then fetchExchange's stringifyDocument, which
// reflows long argument lists) before anything hits the network. This
// text is a REAL CAPTURE, not hand-reflowed: produced by running this
// repo's own unmodified graphqlFetch (src/lib/graphql/server.ts) against
// a real local HTTP listener, adapted from
// web/scripts/capture-graphql-wire-fixture.ts (that script itself
// hardcodes FEATURE_FLAG_REGISTRY_QUERY; this operation's capture used a
// same-mechanism variant script run once against an unmodified
// dev-health-web checkout, output verified byte-for-byte against
// internal/queryapi/server/testdata/wire_capture/featureflagevents_captured.graphql
// and its digest cross-checked independently in Python before being
// pasted here -- see that file's README section and
// query_route_wire_capture_test.go's
// TestRegisteredFeatureFlagEventsDocument_MatchesCapturedWireFixture,
// which asserts this const's digest against that fixture on every run,
// independently of this comment's claim).
const registeredFeatureFlagEventsDocument = `query FeatureFlagEvents($orgId: String!, $flagKey: String, $environment: String, $limit: Int!) {
  featureFlagEvents(
    orgId: $orgId
    flagKey: $flagKey
    environment: $environment
    limit: $limit
  ) {
    events {
      flagKey
      eventType
      prevState
      nextState
      actorType
      environment
      eventTs
      __typename
    }
    totalCount
    degradedReason
    __typename
  }
}`

// registeredFeatureFlagTimeseriesDocument is the registered document for the `featureFlagTimeseries`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/featureflagtimeseries_captured.graphql).
const registeredFeatureFlagTimeseriesDocument = `query FeatureFlagTimeseries($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    timeseries {
      dimension
      dimensionValue
      measure
      buckets {
        date
        value
        __typename
      }
      __typename
    }
    __typename
  }
}`

var featureFlagDocumentRegistrations = []documentRegistration{
	{Operation: "featureFlags", Current: registeredFeatureFlagsDocument},
	{Operation: "featureFlagEvents", Current: registeredFeatureFlagEventsDocument},
	{Operation: "featureFlagTimeseries", Current: registeredFeatureFlagTimeseriesDocument},
}
