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
	"net/http"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/featureflags"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/routeswitch"
)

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

// registeredReviewEdgesDocument is CHAOS-4368 Wave 2's registered document
// for the reviewEdges operation -- same "registered documents only"
// contract registeredFeatureFlagsDocument's doc comment explains, applied
// to a second operation. Copied byte-for-byte from the REAL production
// query web actually sends (web/src/lib/graphql/queries.ts's
// REVIEW_EDGES_QUERY, operation name "ReviewEdges", input variable named
// `$input` of type `ReviewEdgesInput!` -- NOT individual scalar args, a
// different shape than featureFlags's query above) -- learning Wave 1's
// codex-round-3 lesson forward: this text is sourced from the client file
// itself, not reconstructed from the SDL or an operation-inventory doc,
// so the digest this route checks is the digest a real web request
// actually produces.
const registeredReviewEdgesDocument = `query ReviewEdges($input: ReviewEdgesInput!) {
  reviewEdges(input: $input) {
    edges {
      reviewerKey
      authorKey
      reviewerName
      authorName
      reviewsCount
      day
      repoId
      __typename
    }
    totalCount
    __typename
  }
}`

// registeredReviewEdgesV1Document is the text of `reviewEdges` BEFORE the Review Network table asked for the served names and keys instead of the stored reviewer and author strings (CHAOS-8485).
// It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the
// new one rolls out; the operation's ONE current document is registeredReviewEdgesDocument above. Remove it
// with the cleanup ticket once no client sends it (testdata/wire_capture/reviewedges_v1_captured.graphql).
const registeredReviewEdgesV1Document = `query ReviewEdges($input: ReviewEdgesInput!) {
  reviewEdges(input: $input) {
    edges {
      reviewer
      author
      reviewsCount
      day
      repoId
      __typename
    }
    totalCount
    __typename
  }
}`

// registeredCognitiveLoadDocument is CHAOS-4369 Wave 3's registered
// document for the cognitiveLoad operation -- same "registered documents
// only" contract, sourced byte-for-byte from the REAL production query
// (web/src/lib/graphql/queries.ts's COGNITIVE_LOAD_QUERY, operation name
// "CognitiveLoad", input variable named `$input` of type
// `CognitiveLoadInput!` -- same single-input-object shape as
// registeredReviewEdgesDocument above, not featureFlags's individual
// scalar args).
//
// The `developerState` selection (after `reviewRequestLoad`, CHAOS-14628) is NOT from the web file until the web
// change that selects it lands; it is in the form urql prints. The previous text is
// registeredCognitiveLoadV1Document.
const registeredCognitiveLoadDocument = `query CognitiveLoad($input: CognitiveLoadInput!) {
  cognitiveLoad(input: $input) {
    orgId
    teamId
    totalDays
    signals {
      day
      prInterruptionLoad
      contextSpreadCount
      reviewRequestLoad
      developerState
      afterHoursCommitRatio
      weekendCommitRatio
      __typename
    }
    __typename
  }
}`

// registeredCognitiveLoadV1Document is the text cognitiveLoad accepted BEFORE it asked which developer state a signal
// has (developerState, CHAOS-14628): the text CHAOS-4369 Wave 3 registered, byte for byte from web's
// COGNITIVE_LOAD_QUERY and the document acr's catalogue carries. It stays a legacy text (see legacyDigestsByOperation)
// so a web or acr build still sending it keeps working while the new clients roll out; the operation's ONE current
// document is registeredCognitiveLoadDocument above. Wire form, same provenance:
// testdata/wire_form/cognitiveLoad.v1.graphql.
const registeredCognitiveLoadV1Document = `query CognitiveLoad($input: CognitiveLoadInput!) {
  cognitiveLoad(input: $input) {
    orgId
    teamId
    totalDays
    signals {
      day
      prInterruptionLoad
      contextSpreadCount
      reviewRequestLoad
      afterHoursCommitRatio
      weekendCommitRatio
      __typename
    }
    __typename
  }
}`

// registeredComplexityTimeseriesDocument is CHAOS-4369 Wave 3's registered
// document for the complexityTimeseries operation -- same "registered
// documents only" contract, same "sourced from the real client file, not
// reconstructed" discipline as registeredReviewEdgesDocument above. Copied
// byte-for-byte from web/src/lib/graphql/queries.ts's
// COMPLEXITY_TIMESERIES_QUERY, operation name "ComplexityTimeseries",
// input variable named `$input` of type `ComplexityTimeseriesInput!`.
const registeredComplexityTimeseriesDocument = `query ComplexityTimeseries($input: ComplexityTimeseriesInput!) {
  complexityTimeseries(input: $input) {
    points {
      date
      scopeId
      scopeName
      locTotal
      cyclomaticPerKloc
      cyclomaticTotal
      cyclomaticAvg
      highComplexityFunctions
      veryHighComplexityFunctions
      __typename
    }
    totalScope
    __typename
  }
}`

// registeredHotspotsDocument is CHAOS-4369 Wave 3's registered document
// for the hotspots operation (the second of the two Wave 3 operations,
// after complexityTimeseries) -- same "registered documents only"
// contract, same "sourced from the real client file, not reconstructed"
// discipline as registeredReviewEdgesDocument above. Copied byte-for-byte
// from web/src/lib/graphql/queries.ts's HOTSPOTS_QUERY, operation name
// "Hotspots", input variable named `$input` of type `HotspotsInput!`.
const registeredHotspotsDocument = `query Hotspots($input: HotspotsInput!) {
  hotspots(input: $input) {
    rows {
      filePath
      repoId
      repoName
      churnLoc30d
      churnCommits30d
      cyclomaticTotal
      cyclomaticAvg
      blameConcentration
      riskScore
      evidenceUrl
      __typename
    }
    repos {
      repoId
      repoName
      topFilePath
      topRiskScore
      evidenceUrl
      __typename
    }
    __typename
  }
}`

// registeredHotspotsV1Document is the text hotspots accepted BEFORE it asked for `repos` (CHAOS-8488): the text of
// CHAOS-4369 Wave 3. It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps
// working while the new web rolls out; the operation's ONE current document is registeredHotspotsDocument above.
const registeredHotspotsV1Document = `query Hotspots($input: HotspotsInput!) {
  hotspots(input: $input) {
    rows {
      filePath
      repoId
      repoName
      churnLoc30d
      churnCommits30d
      cyclomaticTotal
      cyclomaticAvg
      blameConcentration
      riskScore
      evidenceUrl
      __typename
    }
    __typename
  }
}`

// registeredOperatingReviewV4Document is the text of `operatingReview` BEFORE a metric carried what its change
// failure rate stands on (CHAOS-9630, `changeFailureEvidence`): the text of CHAOS-8981, with `rateState`. It stays a
// legacy text (see legacyDigestsByOperation) beside V1 to V3, so a web build still sending it keeps working. Remove it
// with the cleanup ticket once no client sends it (testdata/wire_capture/operatingreview_v4_captured.graphql).
const registeredOperatingReviewV4Document = `query OperatingReview($orgId: String!, $input: OperatingReviewInput!) {
  operatingReview(orgId: $orgId, input: $input) {
    orgId
    teamId
    weekStart
    priorWeekStart
    sections {
      key
      title
      changed
      improved
      worsened
      metrics {
        key
        label
        value
        unit
        hasData
        scope
        rateState
        delta {
          value
          priorValue
          absolute
          percent
          status
          hasPriorData
          __typename
        }
        __typename
      }
      __typename
    }
    recommendations
    recommendationsEmptyState
    __typename
  }
}`

// registeredOperatingReviewDocument is CHAOS-4352 Wave 4 Lane B's
// (CHAOS-4505) registered document for the operatingReview operation --
// same "registered documents only" contract, same "sourced from the real
// client file, not reconstructed" discipline as every document above.
// Copied byte-for-byte from web/src/lib/graphql/queries.ts's
// OPERATING_REVIEW_QUERY (queries.ts:394-425), operation name
// "OperatingReview", TWO variables -- `$orgId` of type `String!` AND
// `$input` of type `OperatingReviewInput!` -- unlike every other operation
// registered in this file except featureFlags, matching the schema's
// `operatingReview(orgId: String!, input: OperatingReviewInput!)` (the
// $orgId variable is parsed by this route but never trusted for scoping;
// see operatingreview package's doc comment's Authorization section).
//
// The `rateState` line of a metric (the state of change failure rate) is
// NOT from the web file: the web does not select it yet, and sends the V3
// text below. The line is here so the field can be asked for at all (a
// field no registered text selects is unreachable); the web's real wire
// text wins over this one if they differ when the web selects the field.
//
// The `sizing` selection of a section (CHAOS-9873) is NOT from the web file until the web change that selects it
// lands: it sits right after `worsened`, in the form urql prints. A document that selects the section's measure and
// the whole sizing reads the investment section in ISSUE_SIZE; every older text reads it in work units. The web's
// real wire text wins over this one if they differ.
//
// The `degradedReason` selections of a metric (after `changeFailureEvidence`) and of its delta (after `hasPriorData`)
// (CHAOS-13977) are NOT from the web file until the web change that selects them lands; they are in the form urql
// prints. The web's real wire text wins over this one if they differ.
const registeredOperatingReviewDocument = `query OperatingReview($orgId: String!, $input: OperatingReviewInput!) {
  operatingReview(orgId: $orgId, input: $input) {
    orgId
    teamId
    weekStart
    priorWeekStart
    sections {
      key
      title
      changed
      improved
      worsened
      sizing {
        measure
        sizingCoverage
        unsizedUnitCount
        workUnitCount
        __typename
      }
      metrics {
        key
        label
        value
        unit
        hasData
        scope
        rateState
        changeFailureEvidence {
          basis
          deployments
          deploymentsWithStatus
          coverage
          unknownReason
          __typename
        }
        degradedReason
        delta {
          value
          priorValue
          absolute
          percent
          status
          hasPriorData
          degradedReason
          __typename
        }
        __typename
      }
      __typename
    }
    recommendations
    recommendationsEmptyState
    __typename
  }
}`

// registeredOperatingReviewV6Document is the text of `operatingReview` BEFORE a metric and its delta said why a week
// has no value (CHAOS-13977, `degradedReason`): the text of CHAOS-9873, with the section `sizing`. It stays a legacy
// text (see legacyDigestsByOperation) beside V1 to V5, so a web build still sending it keeps working; it reads the
// same answer less the reason. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/operatingreview_v6_captured.graphql).
const registeredOperatingReviewV6Document = `query OperatingReview($orgId: String!, $input: OperatingReviewInput!) {
  operatingReview(orgId: $orgId, input: $input) {
    orgId
    teamId
    weekStart
    priorWeekStart
    sections {
      key
      title
      changed
      improved
      worsened
      sizing {
        measure
        sizingCoverage
        unsizedUnitCount
        workUnitCount
        __typename
      }
      metrics {
        key
        label
        value
        unit
        hasData
        scope
        rateState
        changeFailureEvidence {
          basis
          deployments
          deploymentsWithStatus
          coverage
          unknownReason
          __typename
        }
        delta {
          value
          priorValue
          absolute
          percent
          status
          hasPriorData
          __typename
        }
        __typename
      }
      __typename
    }
    recommendations
    recommendationsEmptyState
    __typename
  }
}`

// registeredOperatingReviewV5Document is the text of `operatingReview` BEFORE the investment section carried its
// measure and sizing coverage (CHAOS-9873, `sizing`): the text of CHAOS-9630, with `changeFailureEvidence`. It stays a
// legacy text (see legacyDigestsByOperation) beside V1 to V4, so a web build still sending it keeps working and
// reads the investment section in work units. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/operatingreview_v5_captured.graphql).
const registeredOperatingReviewV5Document = `query OperatingReview($orgId: String!, $input: OperatingReviewInput!) {
  operatingReview(orgId: $orgId, input: $input) {
    orgId
    teamId
    weekStart
    priorWeekStart
    sections {
      key
      title
      changed
      improved
      worsened
      metrics {
        key
        label
        value
        unit
        hasData
        scope
        rateState
        changeFailureEvidence {
          basis
          deployments
          deploymentsWithStatus
          coverage
          unknownReason
          __typename
        }
        delta {
          value
          priorValue
          absolute
          percent
          status
          hasPriorData
          __typename
        }
        __typename
      }
      __typename
    }
    recommendations
    recommendationsEmptyState
    __typename
  }
}`

// registeredOperatingReviewV3Document is the text of `operatingReview` BEFORE a metric carried the state of change
// failure rate (CHAOS-8981, `rateState`): the text of CHAOS-8516, with `scope`. It stays a legacy text (see
// legacyDigestsByOperation) beside V1 and V2, so a web build still sending it keeps working; it is the text every
// web build sends until the web selects `rateState`. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/operatingreview_v3_captured.graphql).
const registeredOperatingReviewV3Document = `query OperatingReview($orgId: String!, $input: OperatingReviewInput!) {
  operatingReview(orgId: $orgId, input: $input) {
    orgId
    teamId
    weekStart
    priorWeekStart
    sections {
      key
      title
      changed
      improved
      worsened
      metrics {
        key
        label
        value
        unit
        hasData
        scope
        delta {
          value
          priorValue
          absolute
          percent
          status
          hasPriorData
          __typename
        }
        __typename
      }
      __typename
    }
    recommendations
    recommendationsEmptyState
    __typename
  }
}`

// registeredOperatingReviewV2Document is the text of `operatingReview` BEFORE the Operating Review asked for the
// scope of a metric (CHAOS-8516): the text of CHAOS-8115, with hasData and hasPriorData. It stays a legacy text
// (see legacyDigestsByOperation) beside V1, so a web build still sending it keeps working while the new one rolls
// out. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/operatingreview_v2_captured.graphql).
const registeredOperatingReviewV2Document = `query OperatingReview($orgId: String!, $input: OperatingReviewInput!) {
  operatingReview(orgId: $orgId, input: $input) {
    orgId
    teamId
    weekStart
    priorWeekStart
    sections {
      key
      title
      changed
      improved
      worsened
      metrics {
        key
        label
        value
        unit
        hasData
        delta {
          value
          priorValue
          absolute
          percent
          status
          hasPriorData
          __typename
        }
        __typename
      }
      __typename
    }
    recommendations
    recommendationsEmptyState
    __typename
  }
}`

// registeredOperatingReviewV1Document is the text of `operatingReview` BEFORE the Operating Review asked whether each week of a metric holds data (CHAOS-8115).
// It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the
// new one rolls out; the operation's ONE current document is registeredOperatingReviewDocument above. Remove it
// with the cleanup ticket once no client sends it (testdata/wire_capture/operatingreview_v1_captured.graphql).
const registeredOperatingReviewV1Document = `query OperatingReview($orgId: String!, $input: OperatingReviewInput!) {
  operatingReview(orgId: $orgId, input: $input) {
    orgId
    teamId
    weekStart
    priorWeekStart
    sections {
      key
      title
      changed
      improved
      worsened
      metrics {
        key
        label
        value
        unit
        delta {
          value
          priorValue
          absolute
          percent
          status
          __typename
        }
        __typename
      }
      __typename
    }
    recommendations
    recommendationsEmptyState
    __typename
  }
}`

// registeredHomeV6Document is the Home text from before a signal carried its coverage
// (CHAOS-6545: the share of a compounding-risk score's weight that was present,
// `HomeSignal.coverage`): the V5 text plus CHAOS-9072's `rateCoverage`. It stays a legacy text
// so every web build that does not select `coverage` remains accepted. Its fixture is
// testdata/wire_capture/home_v6_captured.graphql.
const registeredHomeV6Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV7Document is the Home text from before a metric and a signal carried
// whether the request's repository filter narrowed them (CHAOS-9093: `MetricDelta.repoFilterApplied`
// and `HomeSignal.repoFilterApplied`): the V6 text plus a signal's `coverage` (CHAOS-6545). It stays
// a legacy text (see legacyDigestsByOperation) so every web build that does not select the field
// remains accepted. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/home_v7_captured.graphql).
const registeredHomeV7Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV8Document is the Home text from before a metric under a repository filter said
// how it was served (CHAOS-9094: `MetricDelta.repoLinkState`, `repoLinkBasis`, `repoLinkMultiRepoItems`
// and `repoLinkCoverage`). It stays a legacy text (see legacyDigestsByOperation) so every web build that
// does not select the fields remains accepted. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/home_v8_captured.graphql).
const registeredHomeV8Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      repoFilterApplied
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      repoFilterApplied
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV9Document is the Home text from before the answer carried why the repositories a
// request names matched nothing (CHAOS-9098: `HomeResult.filterEmptyReason`): the V8 text plus the
// fields that say how a metric under a repository filter was served (CHAOS-9094). It stays a legacy
// text (see legacyDigestsByOperation) so every web build that does not select the field remains
// accepted. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/home_v9_captured.graphql).
const registeredHomeV9Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      repoFilterApplied
      repoLinkState
      repoLinkBasis {
        native
        explicitText
        heuristic
        __typename
      }
      repoLinkMultiRepoItems
      repoLinkCoverage {
        linkedItems
        itemsInWindow
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      repoFilterApplied
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV10Document is the Home text from before a metric carried what its change failure rate stands on
// (CHAOS-9630: `MetricDelta.changeFailureEvidence`): the V9 text plus `filterEmptyReason` (CHAOS-9098). It stays a
// legacy text (see legacyDigestsByOperation) so every web build that does not select the field remains accepted.
// Remove it with the cleanup ticket once no client sends it (testdata/wire_capture/home_v10_captured.graphql).
const registeredHomeV10Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      repoFilterApplied
      repoLinkState
      repoLinkBasis {
        native
        explicitText
        heuristic
        __typename
      }
      repoLinkMultiRepoItems
      repoLinkCoverage {
        linkedItems
        itemsInWindow
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      repoFilterApplied
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredHomeV11Document is the Home text from before a delta carried the value its comparison window stored
// (CHAOS-9817: `MetricDelta.priorValue`): the V10 text plus `changeFailureEvidence` (CHAOS-9630). It stays a legacy
// text (see legacyDigestsByOperation) so every web build that does not select the field remains accepted. Remove it
// with the cleanup ticket once no client sends it (testdata/wire_capture/home_v11_captured.graphql).
const registeredHomeV11Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      repoFilterApplied
      repoLinkState
      repoLinkBasis {
        native
        explicitText
        heuristic
        __typename
      }
      repoLinkMultiRepoItems
      repoLinkCoverage {
        linkedItems
        itemsInWindow
        __typename
      }
      changeFailureEvidence {
        basis
        deployments
        deploymentsWithStatus
        coverage
        unknownReason
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      repoFilterApplied
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredHomeV12Document is the Home text from before a Home signal carried its driver caption
// (CHAOS-8573: `HomeSignal.driver`): the V11 text plus `priorValue` in deltas (CHAOS-9817). It stays a legacy text
// (see legacyDigestsByOperation) so every web build that does not select the field remains accepted. Remove it
// with the cleanup ticket once no client sends it.
const registeredHomeV12Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      priorValue
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      repoFilterApplied
      repoLinkState
      repoLinkBasis {
        native
        explicitText
        heuristic
        __typename
      }
      repoLinkMultiRepoItems
      repoLinkCoverage {
        linkedItems
        itemsInWindow
        __typename
      }
      changeFailureEvidence {
        basis
        deployments
        deploymentsWithStatus
        coverage
        unknownReason
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      repoFilterApplied
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredHomeV13Document is the Home text from before the investment tile said what its share is a share of
// (CHAOS-9624: `ReworkThemeAllocation.measure`, `denominator`, `sizingCoverage`, `unsizedUnitCount`, `workUnitCount`): the
// current text less those five selections. It stays a legacy text (see legacyDigestsByOperation) so every web build that
// does not select them remains accepted. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/home_v13_captured.graphql).
const registeredHomeV13Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      priorValue
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      repoFilterApplied
      repoLinkState
      repoLinkBasis {
        native
        explicitText
        heuristic
        __typename
      }
      repoLinkMultiRepoItems
      repoLinkCoverage {
        linkedItems
        itemsInWindow
        __typename
      }
      changeFailureEvidence {
        basis
        deployments
        deploymentsWithStatus
        coverage
        unknownReason
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      repoFilterApplied
      driver
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredHomeDocument is the registered document for the home
// operation: the wire form of the web app's HOME_QUERY (variables orgId,
// filters, window), kept byte-identical in
// testdata/wire_capture/home_captured.graphql (see that directory's
// README for how the wire form is produced from the web repo's own
// pinned urql). Its selection set covers the schema's own
// type declarations (contracts/graphql/v1/schema.graphql: HomeResult,
// Freshness, HomeFreshnessSource, Coverage, MetricDelta, SparkPoint,
// ReworkThemeAllocation, SummarySentence, HomeTileEntry, HomeTile,
// ConstraintCard, ConstraintEvidence, EventItem, HealthState, HomeSignal,
// ScopeEntityRef, SignalAttribution, SignalAttributionSourceCount,
// SignalAttributionConfidenceCount, HomeLimitingFactor, HomeDataConfidence,
// HomeScopeDataConfidence -- every field each type declares, not a hand-picked
// subset), formatted to match
// this file's other entries' urql-print convention (multi-line,
// `__typename` on every object selection). The digest of the captured
// wire fixture must equal this constant's
// (query_route_wire_capture_test.go's
// TestRegisteredHomeDocument_MatchesCapturedWireFixture); the web repo's
// graphql-wire-parity check runs the current HOME_QUERY against the
// digest registered here. query_route_integration_test.go's
// TestHomeRoute_ReachableOnlyWhenSwitchEnabled proves an in-process
// request built from THIS EXACT constant reaches queryResolver.Home
// (routing/auth gating only -- it does not assert response content),
// and registered_home_document_schema_parity_test.go's
// TestRegisteredHomeDocumentSelectsEveryHomeResultField is the content
// side: it fails the moment this constant's selection set falls behind
// what contracts/graphql/v1/schema.graphql's HomeResult (recursively)
// declares -- the defect class where the schema grows but the registered
// document does not (see the comment below).
//
// Why the selection must track the schema: growing HomeResult's SDL and
// homeResultFromResponse's mapping to the full home payload while leaving
// THIS constant selecting only the original 3 fields
// (freshness/deltas/reworkThemeAllocation) would leave every new field the SDL
// and the resolver now support (summary/tiles/constraint/events/
// healthState/signals/limitingFactor/dataConfidence,
// freshness.latestSuccessfulSyncAt, freshness.sources)
// UNREACHABLE through /query: operationForDocument matches by exact
// document digest (see that function below), so any client selecting a
// new field got a 404 digest-miss even though queryResolver.Home mapped
// it correctly. So this selection set is exhaustive per type.
//
// The line `priorValue` in deltas (CHAOS-9817, the value the comparison window stored), right after
// `hasPriorData`, is NOT a capture either; the web change that selects it puts it at that place.
// The line `driver` in signals (CHAOS-8573, the driver caption), right after `repoFilterApplied`, is NOT a capture
// either; the web change that selects it puts it at that place.
// Two other lines are NOT a capture: `rateState` in deltas (the state of a rate
// that is a ratio of stored counts) and `rateCoverage` after it (the coverage
// of the pull request rework ratio). The web selects neither yet and sends
// the V4 text below; the lines are here because a field no registered text
// selects is unreachable. The web's real capture wins over this text if they
// differ when the web selects the fields (testdata/wire_capture/README.md).
//
// The lines `measure`, `denominator`, `sizingCoverage`, `unsizedUnitCount` and `workUnitCount` in rework theme allocations
// (CHAOS-9624, what the investment tile's share is a share of), after `churnLoc`, are NOT a capture either; the web change
// that selects them puts them at that place.
const registeredHomeDocument = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      priorValue
      spark {
        ts
        value
        __typename
      }
      rateState
      rateCoverage
      repoFilterApplied
      repoLinkState
      repoLinkBasis {
        native
        explicitText
        heuristic
        __typename
      }
      repoLinkMultiRepoItems
      repoLinkCoverage {
        linkedItems
        itemsInWindow
        __typename
      }
      changeFailureEvidence {
        basis
        deployments
        deploymentsWithStatus
        coverage
        unknownReason
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      measure
      denominator
      sizingCoverage
      unsizedUnitCount
      workUnitCount
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      coverage
      repoFilterApplied
      driver
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredHomeV5Document is the Home text from before CHAOS-9072 added
// MetricDelta.rateCoverage: the V4 text plus `rateState`. It was the current
// registered text and no capture, so a client can have been built against it;
// it stays a legacy text so such a client remains accepted. Its fixture is
// testdata/wire_capture/home_v5_captured.graphql.
const registeredHomeV5Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      rateState
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV4Document is the real Home text from before CHAOS-8981
// added MetricDelta.rateState (the state of change failure rate). It stays
// a legacy text so every web build that does not select the state remains
// accepted; it is the text the web sends until it selects `rateState`. Its
// captured wire form is testdata/wire_capture/home_v4_captured.graphql.
const registeredHomeV4Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      attribution {
        items
        sources {
          source
          items
          share
          __typename
        }
        confidence {
          confidence
          items
          share
          __typename
        }
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV3Document is the real Home text from before CHAOS-8102
// added HomeSignal.attribution. It stays a legacy text so the CHAOS-8107
// web build remains accepted while the attribution query rolls out. Its
// captured wire form is testdata/wire_capture/home_v3_captured.graphql.
const registeredHomeV3Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    scopeDataConfidence {
      level
      coveragePct
      lastIngestedAt
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV2Document is the real Home text from before CHAOS-8107
// added scopeDataConfidence. It stays a legacy text so the CHAOS-8169
// web build remains accepted while the scoped-confidence query rolls out.
// Its captured wire form is testdata/wire_capture/home_v2_captured.graphql.
const registeredHomeV2Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      hasData
      hasPriorData
      spark {
        ts
        value
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    __typename
  }
}`

// registeredHomeV1Document is the real Home text from before CHAOS-8169
// added the two per-window data-presence selections. It stays a legacy text
// so deployed web builds continue to resolve while the new query rolls out.
// Its captured wire form is testdata/wire_capture/home_v1_captured.graphql.
const registeredHomeV1Document = `query Home($orgId: String!, $filters: FilterInput, $window: HomeWindowInput) {
  home(orgId: $orgId, filters: $filters, window: $window) {
    freshness {
      lastIngestedAt
      latestSuccessfulSyncAt
      sources {
        provider
        status
        __typename
      }
      coverage {
        reposCoveredPct
        prsLinkedToIssuesPct
        issuesWithCycleStatesPct
        __typename
      }
      __typename
    }
    deltas {
      metric
      label
      value
      unit
      deltaPct
      spark {
        ts
        value
        __typename
      }
      __typename
    }
    reworkThemeAllocation {
      theme
      label
      allocation
      allocationPct
      prsMerged
      churnLoc
      __typename
    }
    summary {
      id
      text
      evidenceLink
      __typename
    }
    tiles {
      key
      value {
        title
        subtitle
        link
        __typename
      }
      __typename
    }
    constraint {
      title
      claim
      evidence {
        label
        link
        __typename
      }
      experiments
      __typename
    }
    events {
      ts
      type
      text
      link
      __typename
    }
    healthState {
      status
      headline
      summary
      asOf
      __typename
    }
    signals {
      id
      title
      metric
      currentValue
      priorValue
      delta
      direction
      severity
      confidence
      affectedScope
      evidenceCount
      whyItMatters
      recommendedAction
      evidenceRef
      category
      scopeEntity {
        id
        displayName
        __typename
      }
      __typename
    }
    limitingFactor {
      claim
      whyItMatters
      recommendedAction
      confidence
      evidenceRef
      __typename
    }
    dataConfidence {
      level
      coveragePct
      connectedSources
      missingSources
      caveats
      __typename
    }
    __typename
  }
}`

// registeredWorkGraphEdgesDocument is CHAOS-4352 Wave 4 Lane A's
// (CHAOS-4504) registered document for the workGraphEdges operation --
// same "registered documents only" contract, same "sourced from the real
// client file, not reconstructed" discipline as
// registeredReviewEdgesDocument above. Copied byte-for-byte from
// web/src/lib/graphql/queries.ts:427's WORK_GRAPH_EDGES_QUERY, operation
// name "WorkGraphEdges", `$orgId`/`$filters` scalar+input arguments (NOT
// a single wrapping `$input` object, a different shape than
// reviewEdges/cognitiveLoad/complexityTimeseries/hotspots above --
// matches featureFlags's individual-argument shape instead).
const registeredWorkGraphEdgesDocument = `query WorkGraphEdges($orgId: String!, $filters: WorkGraphEdgeFilterInput) {
  workGraphEdges(orgId: $orgId, filters: $filters) {
    edges {
      edgeId
      sourceType
      sourceId
      sourceDisplayName
      targetType
      targetId
      targetDisplayName
      edgeType
      provenance
      confidence
      evidence
      repoId
      provider
      theme
      subcategory
      __typename
    }
    totalCount
    pageInfo {
      hasNextPage
      hasPreviousPage
      startCursor
      endCursor
      __typename
    }
    degradedReason
    __typename
  }
}`

// registeredReleaseImpactDocument is the registered document for the
// `releaseImpact` operation: the release impact query the feature flag pages
// send, which selects the `workGraphEdges` root field with the filters
// `nodeId`, `sourceType` and `limit`. It is the exact wire-form text a real
// web client sends (testdata/wire_capture/releaseimpact_captured.graphql).
const registeredReleaseImpactDocument = `query ReleaseImpact($orgId: String!, $filters: WorkGraphEdgeFilterInput) {
  workGraphEdges(orgId: $orgId, filters: $filters) {
    edges {
      edgeId
      sourceType
      sourceId
      targetType
      targetId
      edgeType
      provenance
      confidence
      evidence
      repoId
      provider
      __typename
    }
    totalCount
    pageInfo {
      hasNextPage
      hasPreviousPage
      startCursor
      endCursor
      __typename
    }
    __typename
  }
}`

// registeredWorkUnitTeamAttributionsDocument is the registered document for
// the `workUnitTeamAttributions` operation: the work unit team attribution
// query the investment view sends, the exact wire-form text a real web
// client sends (testdata/wire_capture/workunitteamattributions_captured.graphql).
const registeredWorkUnitTeamAttributionsDocument = `query WorkUnitTeamAttributions($orgId: String!, $workUnitIds: [String!], $teamId: String) {
  workUnitTeamAttributions(
    orgId: $orgId
    workUnitIds: $workUnitIds
    teamId: $teamId
  ) {
    workUnitId
    teamId
    teamName
    source
    confidence
    isPrimary
    memberCount
    evidence
    __typename
  }
}`

// registeredWorkGraphFlowDocument is CHAOS-4504's registered document for
// the workGraphFlow operation. Copied byte-for-byte from
// web/src/lib/graphql/queries.ts:462's WORK_GRAPH_FLOW_QUERY, operation
// name "WorkGraphFlow".
const registeredWorkGraphFlowDocument = `query WorkGraphFlow($orgId: String!, $filters: WorkGraphEdgeFilterInput) {
  workGraphFlow(orgId: $orgId, filters: $filters) {
    rows {
      nodeType
      inflow
      outflow
      __typename
    }
    degradedReason
    __typename
  }
}`

// registeredWorkGraphArtifactsDocument is CHAOS-4504's registered document
// for the workGraphArtifacts operation. Copied byte-for-byte from
// web/src/lib/graphql/queries.ts:477's WORK_GRAPH_ARTIFACTS_QUERY,
// operation name "WorkGraphArtifacts".
const registeredWorkGraphArtifactsDocument = `query WorkGraphArtifacts($orgId: String!, $filters: WorkGraphEdgeFilterInput) {
  workGraphArtifacts(orgId: $orgId, filters: $filters) {
    rows {
      nodeType
      nodeId
      displayName
      degree
      evidence
      __typename
    }
    degradedReason
    __typename
  }
}`

// registeredFlowMatrixDocument is CHAOS-4506 Wave 4's registered document
// for the flowMatrix operation, ONE of the three analytics-touching
// documents in web/src/lib/graphql/queries.ts -- the ONLY one this PR
// registers. Copied byte-for-byte from queries.ts:56-74's
// FLOW_MATRIX_QUERY, operation name "FlowMatrix".
//
// The other two analytics documents, INVESTMENT_BREAKDOWN_QUERY
// (queries.ts:9) and INVESTMENT_FULL_QUERY (queries.ts:222), are
// DELIBERATELY NOT registered here -- both are investment-path-only in
// live traffic (every real caller in investmentFetchers.ts/
// hooks/useInvestment.ts sets useInvestment: true; useAnalytics.ts's
// InvestmentBreakdown caller does too), and this PR's
// internal/analytics port explicitly rejects useInvestment=true rather
// than silently answering with non-investment numbers. Registering
// either of those two documents before the investment-path follow-up
// ticket lands would let real traffic reach that rejection in
// production instead of staying on Python -- register them only once
// that follow-up ships.
//
// FlowMatrix is safe to register precisely because it is NOT gated the
// same way: compile_flow_matrix's TEAM/REPO/WORK_TYPE branch never reads
// use_investment at all (Python source, compiler.py:495-518), and the
// real live caller (web/src/lib/graphql/hooks/useChordFlow.ts) sends
// useInvestment=true on every request for exactly those three
// dimensions -- proven safe by
// TestResolve_FlowMatrix_RealClientShape_BatchUseInvestmentTrueDoesNotReject
// in internal/analytics, not assumed from the document text alone.
const registeredFlowMatrixDocument = `query FlowMatrix($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    flowMatrix {
      nodes {
        id
        label
        dimension
        value
        __typename
      }
      edges {
        source
        target
        value
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredInvestmentBreakdownV1Document is the InvestmentBreakdown text the web sent before it asked for
// `uncategorizedCount` on `evidenceQualityStats`: the text CHAOS-4538 registered. It stays a legacy text (see
// legacyDigestsByOperation), so a web build still sending it, and a client that holds its digest, keep working
// while the new web rolls out; the operation's ONE current document is registeredInvestmentBreakdownDocument below.
const registeredInvestmentBreakdownV1Document = `query InvestmentBreakdown($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    evidenceQualityDistribution
    evidenceQualityStats {
      mean
      stddev
      total
      bandCounts
      __typename
    }
    __typename
  }
}`

// registeredInvestmentBreakdownDocument is CHAOS-4538's registered
// document for the investment-path `analytics` breakdown query -- same
// "registered documents only" contract, same "sourced from the real
// client file, not reconstructed" discipline as every document above.
// Copied byte-for-byte from web/src/lib/graphql/queries.ts's INVESTMENT_BREAKDOWN_QUERY, operation name
// "InvestmentBreakdown". V2 (CHAOS-10351) adds `uncategorizedCount` to `evidenceQualityStats`: how many work units the
// theme mix leaves out for too little text. The previous text is registeredInvestmentBreakdownV1Document.
//
// REGISTRATION SERVES THE DOCUMENT (CHAOS-8702; it was "not enablement" under the per-row switch, chris's ruling in
// CHAOS-4538's brief): the catalog switch serves every registered document and reads no routing row.
//
// This document's name implies "investment-only" but the schema does
// not enforce that: `useInvestment` is a batch-level VARIABLE the web
// client sets inside `$batch` at call time (schema.graphql's
// AnalyticsRequestInput.useInvestment), never pinned in this document's
// text -- see this package's investment.go doc comments for the
// investment-path SQL this operation can now reach.
const registeredInvestmentBreakdownDocument = `query InvestmentBreakdown($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    evidenceQualityDistribution
    evidenceQualityStats {
      mean
      stddev
      total
      bandCounts
      uncategorizedCount
      __typename
    }
    __typename
  }
}`

// registeredInvestmentBreakdownTeamDocument and registeredInvestmentBreakdownRepositoryDocument are CHAOS-12698's
// registered documents for acr's scoped investment breakdowns -- same contract as registeredInvestmentBreakdownDocument
// above. Each body is that document's CURRENT text byte for byte; only the operation name differs
// ("InvestmentBreakdownTeam", "InvestmentBreakdownRepository"). acr maps each operation it serves to ONE row of this
// registry by name, and serves a team-scoped and a repository-scoped breakdown as separate policy entries (scope level
// TEAM or REPO, exactly one id), so each needs its own name and therefore its own digest. Neither has a legacy text:
// no client ever sent the V1 text under these names.
//
// Since CHAOS-12999 each also selects evidenceQualityStats.sizedUnitCount; the text before it is retired (a request
// with it gets 404 UNREGISTERED_DOCUMENT). Nothing else differs. The analytics resolver already applies the batch scope: TEAM weights each repository by the
// team's owner share (teamscope.RepoShare), REPO filters on repo_id. These documents add no resolver, schema, scope or
// class-gate behaviour: the root is `analytics`, so the MCP class row is mcp:analytics, as for investmentBreakdown.
//
// Literal text, not built from the const above: cmd/registrydump reads every registered*Document const as a string
// literal and refuses any other expression. TestInvestmentBreakdownScopedDocuments_AreTheBreakdownTextUnderTheirOwnName
// pins the equality instead, so the three bodies cannot drift.
const registeredInvestmentBreakdownTeamDocument = `query InvestmentBreakdownTeam($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    evidenceQualityDistribution
    evidenceQualityStats {
      mean
      stddev
      total
      bandCounts
      uncategorizedCount
      sizedUnitCount
      __typename
    }
    __typename
  }
}`

// registeredInvestmentBreakdownRepositoryDocument: see registeredInvestmentBreakdownTeamDocument above.
const registeredInvestmentBreakdownRepositoryDocument = `query InvestmentBreakdownRepository($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    evidenceQualityDistribution
    evidenceQualityStats {
      mean
      stddev
      total
      bandCounts
      uncategorizedCount
      sizedUnitCount
      __typename
    }
    __typename
  }
}`

// registeredTeamWorkItemBreakdownDocument is CHAOS-13017's registered document for acr's work-item team breakdown
// (CHAOS-13001): the investmentBreakdown body byte for byte under its own operation name "TeamWorkItemBreakdown". acr maps
// each operation it serves to ONE row of this registry by name, and serves the work-item basis (batch.useInvestment
// forced false, dimension TEAM) apart from the investment basis (forced true), so it needs its own name and digest.
// Ops behaviour does not change: with dimension TEAM and useInvestment false or unset, resolveUseInvestment reads the
// work-item path (analytics/investment.go). Like the other scoped texts since CHAOS-12999 it also selects
// evidenceQualityStats.sizedUnitCount. Literal text for cmd/registrydump;
// TestInvestmentBreakdownScopedDocuments_AreTheBreakdownTextUnderTheirOwnName pins the body equality.
const registeredTeamWorkItemBreakdownDocument = `query TeamWorkItemBreakdown($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    evidenceQualityDistribution
    evidenceQualityStats {
      mean
      stddev
      total
      bandCounts
      uncategorizedCount
      sizedUnitCount
      __typename
    }
    __typename
  }
}`

// registeredInvestmentEvidenceQualityDocument is CHAOS-8104's registered
// document for the Investment Evidence table's served mean-by-group column.
// Its text is the captured wire document that CHAOS-8745's browser client
// sent, not a schema-derived reconstruction. The capture fixture and its
// digest test keep this registration aligned with that client request.
//
// Registration serves this document through the catalog switch. It does not
// add a resolver, a route handler, or an MCP class: the document selects the
// existing analytics root, whose MCP class remains mcp:analytics.
const registeredInvestmentEvidenceQualityDocument = `query InvestmentEvidenceQuality($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    evidenceQualityByGroup {
      key
      label
      mean
      total
      __typename
    }
    __typename
  }
}`

// registeredInvestmentFullV1Document is the InvestmentFull text the web sent before CHAOS-9808: coverage without
// sizingCoverage and unsizedUnitCount. Kept registered (legacyDigestsByOperation) so a web build of either side of the
// rollout routes.
const registeredInvestmentFullV1Document = `query InvestmentFull($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    sankey {
      nodes {
        id
        label
        dimension
        value
        __typename
      }
      edges {
        source
        target
        value
        __typename
      }
      coverage {
        teamCoverage
        repoCoverage
        __typename
      }
      unit
      __typename
    }
    __typename
  }
}`

// registeredInvestmentFullDocument is CHAOS-4538's registered document
// for the combined investment breakdowns+sankey `analytics` query --
// same contract as registeredInvestmentBreakdownDocument above. Copied
// byte-for-byte from web/src/lib/graphql/queries.ts:223-252's
// INVESTMENT_FULL_QUERY, operation name "InvestmentFull".
//
// Deliberately NOT registered here: INVESTMENT_SANKEY_QUERY
// (queries.ts:32) -- it is dead and is being deleted in parallel under
// CHAOS-4496; a dead document must not be registered as if it carried
// traffic. This document's own `sankey { ... coverage { ... } }`
// selection includes SankeyResult.Coverage. That field was hardcoded
// nil when this document was first registered -- and once the routing
// row was enabled, that reached users as "Not reported" on the
// Allocation coverage tiles. It is now computed
// (internal/analytics/sankeycoverage.go), so every field this document
// selects is populatable and the registered-document field gate needs
// no exception for it.
const registeredInvestmentFullDocument = `query InvestmentFull($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    sankey {
      nodes {
        id
        label
        dimension
        value
        __typename
      }
      edges {
        source
        target
        value
        __typename
      }
      coverage {
        teamCoverage
        repoCoverage
        sizingCoverage
        unsizedUnitCount
        __typename
      }
      unit
      __typename
    }
    __typename
  }
}`

// registeredCapacityForecastDocument is CHAOS-5349's registered document
// for the capacityForecast operation -- the on-demand Monte Carlo, one of
// the three capacity/forecast operations this ticket moves off Python.
//
// Same "registered documents only" contract as every const above: this is
// the urql WIRE FORM, not the source text in
// web/src/lib/graphql/queries.ts. urql's cacheExchange runs formatDocument
// (injecting the __typename selections visible below) and fetchExchange
// runs stringifyDocument before the bytes leave the browser, so a const
// copied from the source file digests to a value no real client ever
// sends -- which is exactly the defect CHAOS-4696 found sitting live on
// featureFlags. Produced by the web repo's OWN wire-parity tooling
// (web/scripts/graphql-wire-parity.ts's wireForm), which is the same
// function its CI check compares this registry against; the featureFlags
// fixture under testdata/wire_capture remains the independent, real-HTTP
// proof that wireForm's output IS what a real fetch() puts on the wire.
// Source const: CAPACITY_FORECAST_QUERY, queries.ts:236.
//
// The `backlogState` and `backlogAsOfDay` selections (after `backlogSize`, CHAOS-7508) are NOT from the web file until
// the web change that selects them lands; they are in the form urql prints. The previous text is
// registeredCapacityForecastV3Document.
const registeredCapacityForecastDocument = `query CapacityForecast($orgId: String!, $input: CapacityForecastInput) {
  capacityForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    backlogState
    backlogAsOfDay
    targetItems
    targetDate
    p50Date
    p85Date
    p95Date
    p50Days
    p85Days
    p95Days
    p50Items
    p85Items
    p95Items
    throughputMean
    throughputStddev
    historyDays
    insufficientHistory
    highVariance
    completionDistribution {
      runs
      unfinishedRuns
      horizonDays
      days {
        value
        count
        cumulativeShare
        __typename
      }
      items {
        value
        count
        cumulativeShare
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredCapacityCompletionDistributionDocument is CHAOS-8598's per-team read document: one team's capacityForecast, selecting only
// completionDistribution{days items}. It is the MCP run_operation read of the Monte Carlo histograms. The text is the wire form (urql formatDocument + stringifyDocument, so __typename is injected) of the web source const the graphql-wire-parity gate pairs it with.
// The whole input is ONE variable ($input: CapacityForecastInput): acr refuses a variable nested in a literal argument. The client supplies
// {teamId}; historyDays and simulations default in the SDL input type (90 and 10000; 10000 is mcpMaxSimulations). The operation key differs from the GraphQL root (capacityForecast) because a digest maps to exactly one operation.
const registeredCapacityCompletionDistributionDocument = `query CapacityCompletionDistribution($orgId: String!, $input: CapacityForecastInput) {
  capacityForecast(orgId: $orgId, input: $input) {
    completionDistribution {
      days {
        value
        count
        __typename
      }
      items {
        value
        count
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredCapacityForecastV3Document is the text capacityForecast accepted BEFORE it asked how its backlogSize was
// found (backlogState, backlogAsOfDay, CHAOS-7508): the text CHAOS-8477 registered. It stays a legacy text (see
// legacyDigestsByOperation), beside V2 below, so a web build still sending it keeps working while the new web
// rolls out; the operation's ONE current document is registeredCapacityForecastDocument above. Wire form, same
// provenance: testdata/wire_form/capacityForecast.v3.graphql.
const registeredCapacityForecastV3Document = `query CapacityForecast($orgId: String!, $input: CapacityForecastInput) {
  capacityForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    targetItems
    targetDate
    p50Date
    p85Date
    p95Date
    p50Days
    p85Days
    p95Days
    p50Items
    p85Items
    p95Items
    throughputMean
    throughputStddev
    historyDays
    insufficientHistory
    highVariance
    completionDistribution {
      runs
      unfinishedRuns
      horizonDays
      days {
        value
        count
        cumulativeShare
        __typename
      }
      items {
        value
        count
        cumulativeShare
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredCapacityForecastV2Document is the text capacityForecast accepted BEFORE it asked for `runs` and for
// `cumulativeShare` on the bins of completionDistribution (CHAOS-8477): the text CHAOS-7994 registered. It stays a
// legacy text (see legacyDigestsByOperation), beside V3 above, so a web build still sending it keeps working
// while the new web rolls out; the operation's ONE current document is registeredCapacityForecastDocument above.
// Wire form, same provenance: testdata/wire_form/capacityForecast.v2.graphql.
const registeredCapacityForecastV2Document = `query CapacityForecast($orgId: String!, $input: CapacityForecastInput) {
  capacityForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    targetItems
    targetDate
    p50Date
    p85Date
    p95Date
    p50Days
    p85Days
    p95Days
    p50Items
    p85Items
    p95Items
    throughputMean
    throughputStddev
    historyDays
    insufficientHistory
    highVariance
    completionDistribution {
      days {
        value
        count
        __typename
      }
      items {
        value
        count
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredCapacityForecastsDocument is CHAOS-5349's registered document
// for the capacityForecasts operation -- the persisted-row connection,
// which reads what the native worker executor already writes.
//
// Same wire-form provenance as registeredCapacityForecastDocument above.
// Source const: CAPACITY_FORECASTS_QUERY, queries.ts:330.
//
// The `backlogState` and `backlogAsOfDay` selections of the node (after `backlogSize`, CHAOS-7508) are NOT from the
// web file until the web change that selects them lands; they are in the form urql prints. A stored forecast serves
// both as null. The previous text is registeredCapacityForecastsV1Document.
const registeredCapacityForecastsDocument = `query CapacityForecasts($orgId: String!, $filters: CapacityForecastFilterInput) {
  capacityForecasts(orgId: $orgId, filters: $filters) {
    edges {
      node {
        forecastId
        computedAt
        teamId
        workScopeId
        backlogSize
        backlogState
        backlogAsOfDay
        targetItems
        targetDate
        p50Date
        p85Date
        p95Date
        p50Days
        p85Days
        p95Days
        p50Items
        p85Items
        p95Items
        throughputMean
        throughputStddev
        historyDays
        insufficientHistory
        highVariance
        __typename
      }
      cursor
      __typename
    }
    pageInfo {
      hasNextPage
      hasPreviousPage
      startCursor
      endCursor
      __typename
    }
    totalCount
    __typename
  }
}`

// registeredCapacityForecastsV1Document is the text capacityForecasts accepted BEFORE its node asked how backlogSize was
// found (backlogState, backlogAsOfDay, CHAOS-7508): the text CHAOS-5349 registered. It stays a legacy text (see
// legacyDigestsByOperation) so a web or acr build still sending it keeps working while the new clients roll out; the
// operation's ONE current document is registeredCapacityForecastsDocument above. Wire form, same provenance:
// testdata/wire_form/capacityForecasts.v1.graphql.
const registeredCapacityForecastsV1Document = `query CapacityForecasts($orgId: String!, $filters: CapacityForecastFilterInput) {
  capacityForecasts(orgId: $orgId, filters: $filters) {
    edges {
      node {
        forecastId
        computedAt
        teamId
        workScopeId
        backlogSize
        targetItems
        targetDate
        p50Date
        p85Date
        p95Date
        p50Days
        p85Days
        p95Days
        p50Items
        p85Items
        p95Items
        throughputMean
        throughputStddev
        historyDays
        insufficientHistory
        highVariance
        __typename
      }
      cursor
      __typename
    }
    pageInfo {
      hasNextPage
      hasPreviousPage
      startCursor
      endCursor
      __typename
    }
    totalCount
    __typename
  }
}`

// registeredThroughputForecastDocument is CHAOS-5349's registered document
// for the throughputForecast operation -- the rolling-window model, the
// largest of the three and the only one with no pre-existing Go kernel.
//
// Same wire-form provenance as registeredCapacityForecastDocument above.
// Source const: THROUGHPUT_FORECAST_QUERY, queries.ts:264.
//
// The `backlogState` and `backlogAsOfDay` selections (after `backlogSize`) and the `grainCount` selection of
// estimateCoverage (CHAOS-8167, CHAOS-8172) are NOT from the web file until the web change that selects them lands;
// they are in the form urql prints. The web's real wire text wins over this one if they differ. The `degradedReason`
// selection (after `backlogAsOfDay`, CHAOS-14142) is in the same state: the previous text is
// registeredThroughputForecastV2Document. So are the newest-day selections of CHAOS-7508 (`wipCongestionState`,
// `wipCongestionAsOfDay`, `wipCongestionGrainCount` after wipCongestion; `state`, `asOfDay`, `grainCount` of staleWip;
// `state`, `asOfDay` of estimateCoverage): the previous text is registeredThroughputForecastV3Document. So are the two state selections of CHAOS-14629 (`reviewBottleneckState`, `incidentLoadState`): the previous text is registeredThroughputForecastV4Document.
const registeredThroughputForecastDocument = `query ThroughputForecast($orgId: String!, $input: ThroughputForecastInput!) {
  throughputForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    backlogState
    backlogAsOfDay
    degradedReason
    historyWeeks
    p50Weeks
    p75Weeks
    p90Weeks
    insufficientHistory
    rollingWindows {
      windowWeeks
      meanWeeklyThroughput
      sampleCount
      insufficientHistory
      __typename
    }
    primaryRisk {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    wipCongestion {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    wipCongestionState
    wipCongestionAsOfDay
    wipCongestionGrainCount
    staleWip {
      p50AgeHours
      p90AgeHours
      state
      asOfDay
      grainCount
      __typename
    }
    estimateCoverage {
      ratio
      estimatedCount
      unestimatedCount
      backlogSize
      grainCount
      state
      asOfDay
      __typename
    }
    reviewBottleneck {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    reviewBottleneckState
    incidentLoad {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    incidentLoadState
    __typename
  }
}`

// registeredThroughputForecastV4Document is the text throughputForecast accepted BEFORE it asked how the review latency of
// reviewBottleneck and the incident rate of incidentLoad were read (CHAOS-14629): the text CHAOS-7508 registered. It stays a
// legacy text (see legacyDigestsByOperation) so a web or acr build still sending it keeps working while the new clients roll
// out; it reads the same answer less the two state fields. The operation's ONE current document is
// registeredThroughputForecastDocument. Wire form, same provenance: testdata/wire_form/throughputForecast.v4.graphql.
const registeredThroughputForecastV4Document = `query ThroughputForecast($orgId: String!, $input: ThroughputForecastInput!) {
  throughputForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    backlogState
    backlogAsOfDay
    degradedReason
    historyWeeks
    p50Weeks
    p75Weeks
    p90Weeks
    insufficientHistory
    rollingWindows {
      windowWeeks
      meanWeeklyThroughput
      sampleCount
      insufficientHistory
      __typename
    }
    primaryRisk {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    wipCongestion {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    wipCongestionState
    wipCongestionAsOfDay
    wipCongestionGrainCount
    staleWip {
      p50AgeHours
      p90AgeHours
      state
      asOfDay
      grainCount
      __typename
    }
    estimateCoverage {
      ratio
      estimatedCount
      unestimatedCount
      backlogSize
      grainCount
      state
      asOfDay
      __typename
    }
    reviewBottleneck {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    incidentLoad {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    __typename
  }
}`

// registeredThroughputForecastV3Document is the text throughputForecast accepted BEFORE it asked which newest day
// staleWip, estimateCoverage and the current WIP of wipCongestion are read from (CHAOS-7508): the text CHAOS-14142
// registered. It stays a legacy text (see legacyDigestsByOperation) so a web or acr build still sending it keeps working
// while the new clients roll out; it reads the same answer less the seven fields. The operation's ONE current document
// is registeredThroughputForecastDocument. Wire form, same provenance: testdata/wire_form/throughputForecast.v3.graphql.
const registeredThroughputForecastV3Document = `query ThroughputForecast($orgId: String!, $input: ThroughputForecastInput!) {
  throughputForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    backlogState
    backlogAsOfDay
    degradedReason
    historyWeeks
    p50Weeks
    p75Weeks
    p90Weeks
    insufficientHistory
    rollingWindows {
      windowWeeks
      meanWeeklyThroughput
      sampleCount
      insufficientHistory
      __typename
    }
    primaryRisk {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    wipCongestion {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    staleWip {
      p50AgeHours
      p90AgeHours
      __typename
    }
    estimateCoverage {
      ratio
      estimatedCount
      unestimatedCount
      backlogSize
      grainCount
      __typename
    }
    reviewBottleneck {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    incidentLoad {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    __typename
  }
}`

// registeredThroughputForecastV2Document is the text throughputForecast accepted BEFORE it asked for the nullable
// degradedReason (CHAOS-14142): the text CHAOS-8167 and CHAOS-8172 registered. It stays a legacy text (see
// legacyDigestsByOperation) so a web build still sending it keeps working while the new web rolls out; it reads the
// same answer less the one field. The operation's ONE current document is registeredThroughputForecastDocument.
// Wire form, same provenance: testdata/wire_form/throughputForecast.v2.graphql.
const registeredThroughputForecastV2Document = `query ThroughputForecast($orgId: String!, $input: ThroughputForecastInput!) {
  throughputForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    backlogState
    backlogAsOfDay
    historyWeeks
    p50Weeks
    p75Weeks
    p90Weeks
    insufficientHistory
    rollingWindows {
      windowWeeks
      meanWeeklyThroughput
      sampleCount
      insufficientHistory
      __typename
    }
    primaryRisk {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    wipCongestion {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    staleWip {
      p50AgeHours
      p90AgeHours
      __typename
    }
    estimateCoverage {
      ratio
      estimatedCount
      unestimatedCount
      backlogSize
      grainCount
      __typename
    }
    reviewBottleneck {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    incidentLoad {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    __typename
  }
}`

// registeredThroughputForecastV1Document is the text throughputForecast accepted BEFORE it asked how the backlog was
// found and how many coverage grains were read (CHAOS-8167, CHAOS-8172): the text CHAOS-5349 registered. It stays a
// legacy text (see legacyDigestsByOperation) so a web build still sending it keeps working while the new web rolls
// out; it reads the same answer less the three fields. The operation's ONE current document is
// registeredThroughputForecastDocument above. Wire form, same provenance: testdata/wire_form/throughputForecast.v1.graphql.
const registeredThroughputForecastV1Document = `query ThroughputForecast($orgId: String!, $input: ThroughputForecastInput!) {
  throughputForecast(orgId: $orgId, input: $input) {
    forecastId
    computedAt
    teamId
    workScopeId
    backlogSize
    historyWeeks
    p50Weeks
    p75Weeks
    p90Weeks
    insufficientHistory
    rollingWindows {
      windowWeeks
      meanWeeklyThroughput
      sampleCount
      insufficientHistory
      __typename
    }
    primaryRisk {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    wipCongestion {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    staleWip {
      p50AgeHours
      p90AgeHours
      __typename
    }
    estimateCoverage {
      ratio
      estimatedCount
      unestimatedCount
      backlogSize
      __typename
    }
    reviewBottleneck {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
    incidentLoad {
      kind
      score
      label
      value
      threshold
      active
      __typename
    }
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

// registeredCompoundingRiskV1Document is the text of `compoundingRisk` BEFORE a point carried its coverage (CHAOS-6545:
// the share of the score's weight that was present). It stays a legacy text (see legacyDigestsByOperation) beside the
// current one, so a web build still sending it keeps working; it is the text every web build sends until the web selects
// `coverage`. Remove it with the cleanup ticket once no client sends it
// (testdata/wire_capture/compoundingrisk_v1_captured.graphql).
const registeredCompoundingRiskV1Document = `query CompoundingRisk($orgId: String!, $filter: CompoundingRiskFilterInput = null) {
  compoundingRisk(orgId: $orgId, filter: $filter) {
    orgId
    breakout
    generatedAt
    rows {
      day
      scope
      scopeId
      scopeLabel
      score
      severity
      computedAt
      components {
        churnNorm
        complexityNorm
        ownershipNorm
        reviewNorm
        reworkChurn
        complexityDelta
        ownershipGini
        singleOwnerRatio
        reviewLatencyP90h
        __typename
      }
      weights {
        churn
        complexity
        ownership
        review
        __typename
      }
      thresholds {
        elevated
        high
        __typename
      }
      __typename
    }
    trend {
      day
      score
      severity
      __typename
    }
    __typename
  }
}`

// registeredCompoundingRiskV2Document is the text of `compoundingRisk` BEFORE a point's components carried the
// 30-day review window (CHAOS-9400): V1 plus `coverage` after `score` (CHAOS-6545). It stays a legacy text beside the
// current one, so a web build or an acr catalogue still sending it keeps working
// (testdata/wire_capture/compoundingrisk_v2_captured.graphql).
const registeredCompoundingRiskV2Document = `query CompoundingRisk($orgId: String!, $filter: CompoundingRiskFilterInput = null) {
  compoundingRisk(orgId: $orgId, filter: $filter) {
    orgId
    breakout
    generatedAt
    rows {
      day
      scope
      scopeId
      scopeLabel
      score
      coverage
      severity
      computedAt
      components {
        churnNorm
        complexityNorm
        ownershipNorm
        reviewNorm
        reworkChurn
        complexityDelta
        ownershipGini
        singleOwnerRatio
        reviewLatencyP90h
        __typename
      }
      weights {
        churn
        complexity
        ownership
        review
        __typename
      }
      thresholds {
        elevated
        high
        __typename
      }
      __typename
    }
    trend {
      day
      score
      severity
      __typename
    }
    __typename
  }
}`

// registeredCompoundingRiskDocument is the registered document for the
// `compoundingRisk` operation: the text of V2 with three lines, `mergedPrs30d`,
// `reviewedPrs30d` and `reviewShare30d` after `reviewLatencyP90h` in each
// row's components (CHAOS-9400: the 30-day review window behind the review
// input). The web sends exactly this text once it selects the window
// (testdata/wire_capture/compoundingrisk_captured.graphql).
const registeredCompoundingRiskDocument = `query CompoundingRisk($orgId: String!, $filter: CompoundingRiskFilterInput = null) {
  compoundingRisk(orgId: $orgId, filter: $filter) {
    orgId
    breakout
    generatedAt
    rows {
      day
      scope
      scopeId
      scopeLabel
      score
      coverage
      severity
      computedAt
      components {
        churnNorm
        complexityNorm
        ownershipNorm
        reviewNorm
        reworkChurn
        complexityDelta
        ownershipGini
        singleOwnerRatio
        reviewLatencyP90h
        mergedPrs30d
        reviewedPrs30d
        reviewShare30d
        __typename
      }
      weights {
        churn
        complexity
        ownership
        review
        __typename
      }
      thresholds {
        elevated
        high
        __typename
      }
      __typename
    }
    trend {
      day
      score
      severity
      __typename
    }
    __typename
  }
}`

// registeredTestOpsPipelineDocument is the registered document for the `testOpsPipeline`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/testopspipeline_captured.graphql): the V1 text plus `scope` on every timeseries
// (CHAOS-9736, CHAOS-9745), so the Govern area can tell the org series from a team series.
// CHAOS-13868: it also selects `filterEmptyReason`, the server's reason for an empty team-scoped answer; the text before stays accepted
// as a legacy text. CHAOS-14845: every timeseries bucket also selects `reportCompleteness` (the Tests tab marks a day whose runs
// are not known to be complete); the text before stays accepted as a legacy text (V3).
const registeredTestOpsPipelineDocument = `query TestOpsPipeline($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    timeseries {
      dimension
      dimensionValue
      scope
      measure
      buckets {
        date
        value
        reportCompleteness {
          reportRuns
          partialRuns
          unmarkedRuns
          unmeasuredDays
          __typename
        }
        __typename
      }
      __typename
    }
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredTestOpsPipelineV3Document is the text of `testOpsPipeline` BEFORE the web selected `reportCompleteness` on the
// timeseries buckets (CHAOS-14845; testdata/wire_capture/testopspipeline_v3_captured.graphql): the CHAOS-13868 text. It stays a
// legacy text (see legacyDigestsByOperation) so a web build still sending it keeps working while the new web rolls out.
// Remove it with the cleanup ticket once no client sends it.
const registeredTestOpsPipelineV3Document = `query TestOpsPipeline($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    timeseries {
      dimension
      dimensionValue
      scope
      measure
      buckets {
        date
        value
        __typename
      }
      __typename
    }
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredTestOpsPipelineV2Document is the text of `testOpsPipeline` BEFORE the web selected `filterEmptyReason` (CHAOS-13868;
// testdata/wire_capture/testopspipeline_v2_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web build still sending it
// keeps working while the new web rolls out. Remove it with the cleanup ticket once no client sends it.
const registeredTestOpsPipelineV2Document = `query TestOpsPipeline($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    timeseries {
      dimension
      dimensionValue
      scope
      measure
      buckets {
        date
        value
        __typename
      }
      __typename
    }
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredTestOpsPipelineV1Document is the text of `testOpsPipeline` BEFORE the web selected `scope`
// (testdata/wire_capture/testopspipeline_v1_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web
// build still sending it keeps working while the new web rolls out. Remove it with the cleanup ticket once no
// client sends it.
const registeredTestOpsPipelineV1Document = `query TestOpsPipeline($orgId: String!, $batch: AnalyticsRequestInput!) {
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
    breakdowns {
      dimension
      measure
      items {
        key
        value
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredTestOpsCoverageDocument is the registered document for the `testOpsCoverage`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/testopscoverage_captured.graphql): the V1 text plus `scope` on every timeseries
// (CHAOS-9736, CHAOS-9745), so the Govern area can tell the org series from a team series.
// CHAOS-13868: it also selects `filterEmptyReason`, the server's reason for an empty team-scoped answer; the text before stays accepted
// as a legacy text.
const registeredTestOpsCoverageDocument = `query TestOpsCoverage($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    timeseries {
      dimension
      dimensionValue
      scope
      measure
      buckets {
        date
        value
        __typename
      }
      __typename
    }
    breakdowns {
      dimension
      measure
      items {
        key
        value
        label
        __typename
      }
      __typename
    }
    filterEmptyReason
    __typename
  }
}`

// registeredTestOpsCoverageV2Document is the text of `testOpsCoverage` BEFORE the web selected `filterEmptyReason` (CHAOS-13868;
// testdata/wire_capture/testopscoverage_v2_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web build still sending it
// keeps working while the new web rolls out. Remove it with the cleanup ticket once no client sends it.
const registeredTestOpsCoverageV2Document = `query TestOpsCoverage($orgId: String!, $batch: AnalyticsRequestInput!) {
  analytics(orgId: $orgId, batch: $batch) {
    timeseries {
      dimension
      dimensionValue
      scope
      measure
      buckets {
        date
        value
        __typename
      }
      __typename
    }
    breakdowns {
      dimension
      measure
      items {
        key
        value
        label
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredTestOpsCoverageV1Document is the text of `testOpsCoverage` BEFORE the web selected `scope`
// (testdata/wire_capture/testopscoverage_v1_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web
// build still sending it keeps working while the new web rolls out. Remove it with the cleanup ticket once no
// client sends it.
const registeredTestOpsCoverageV1Document = `query TestOpsCoverage($orgId: String!, $batch: AnalyticsRequestInput!) {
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
    breakdowns {
      dimension
      measure
      items {
        key
        value
        label
        __typename
      }
      __typename
    }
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

// registeredCoverageBaselinesDocument is the registered document for the
// `coverageBaselines` operation (CHAOS-8111, Go-only: no Python resolver
// exists), the exact wire-form text the web client sends
// (testdata/wire_capture/coveragebaselines_captured.graphql; the wire form of
// TESTOPS_COVERAGE_BASELINES_QUERY, computed with the web's pinned urql).
const registeredCoverageBaselinesDocument = `query CoverageBaselines($orgId: String!, $endDate: Date!, $repoIds: [String!], $teamIds: [String!]) {
  coverageBaselines(
    orgId: $orgId
    endDate: $endDate
    repoIds: $repoIds
    teamIds: $teamIds
  ) {
    repoId
    repoName
    lineBaselinePct
    lineDays
    branchBaselinePct
    branchDays
    __typename
  }
}`

// registeredCoverageScopeBaselineV1Document is the unscoped text accepted
// before CHAOS-8682. Keep it as a legacy document while older web builds roll
// out.
const registeredCoverageScopeBaselineV1Document = `query CoverageScopeBaseline($orgId: String!, $endDate: Date!) {
  coverageScopeBaseline(orgId: $orgId, endDate: $endDate) {
    lineBaselinePct
    lineDays
    __typename
  }
}`

// registeredCoverageScopeBaselineDocument is the scoped registered document
// for the `coverageScopeBaseline` operation (CHAOS-8682, Go-only: no Python
// resolver exists). It is the exact wire form of the web's
// TESTOPS_COVERAGE_SCOPE_BASELINE_QUERY, produced with the web's pinned urql
// and captured at testdata/wire_capture/coveragescopebaseline_captured.graphql.
const registeredCoverageScopeBaselineDocument = `query CoverageScopeBaseline($orgId: String!, $endDate: Date!, $repoIds: [String!], $teamIds: [String!]) {
  coverageScopeBaseline(
    orgId: $orgId
    endDate: $endDate
    repoIds: $repoIds
    teamIds: $teamIds
  ) {
    lineBaselinePct
    lineDays
    __typename
  }
}`

// registeredSourceHealthDocument is the registered document for the
// `sourceHealth` operation (CHAOS-8906, Go-only: no Python resolver exists):
// the member-level source health of the caller's organization. It carries no
// error text. testdata/wire_capture/sourcehealth_captured.graphql is its wire
// form.
const registeredSourceHealthDocument = `query SourceHealth($orgId: String!) {
  sourceHealth(orgId: $orgId) {
    provider
    scope
    lastSyncAt
    lastFailure {
      occurredAt
      stage
      __typename
    }
    __typename
  }
}`

// registeredTestopsJobFailuresDocument is the registered document for the
// `testopsJobFailures` operation (CHAOS-8513, Go-only: no Python resolver
// exists), the exact wire-form text the web client sends
// (testdata/wire_capture/testopsjobfailures_captured.graphql; the wire form of
// TESTOPS_JOB_FAILURES_QUERY, computed with the web's pinned urql).
// CHAOS-13868: it also selects `filterEmptyReason`, the server's reason for an empty team-scoped answer; the text before stays accepted
// as a legacy text.
const registeredTestopsJobFailuresDocument = `query TestOpsJobFailures($orgId: String!, $input: TestOpsJobFailuresInput!) {
  testopsJobFailures(orgId: $orgId, input: $input) {
    groups {
      workflowName
      jobName
      provider
      runs
      failedRuns
      failureRate
      __typename
    }
    totalCount
    truncated
    filterEmptyReason
    __typename
  }
}`

// registeredTestopsJobFailuresV1Document is the text of `testopsJobFailures` BEFORE the web selected `filterEmptyReason` (CHAOS-13868;
// testdata/wire_capture/testopsjobfailures_v1_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web build still sending it
// keeps working while the new web rolls out. Remove it with the cleanup ticket once no client sends it.
const registeredTestopsJobFailuresV1Document = `query TestOpsJobFailures($orgId: String!, $input: TestOpsJobFailuresInput!) {
  testopsJobFailures(orgId: $orgId, input: $input) {
    groups {
      workflowName
      jobName
      provider
      runs
      failedRuns
      failureRate
      __typename
    }
    totalCount
    truncated
    __typename
  }
}`

// registeredTestopsTestWindowDocument is the registered document for the
// `testopsTestWindow` operation (CHAOS-13773, Go-only: no Python resolver
// exists), the wire-form text the web client sends
// (testdata/wire_capture/testopstestwindow_captured.graphql). The web query
// (CHAOS-13774) must produce this exact text.
// CHAOS-13868: it also selects `filterEmptyReason`, the server's reason for an empty team-scoped answer; the text before stays accepted
// as a legacy text. It also selects `reportCompleteness` (partial, unmarked and unmeasured report runs); the text before
// (V2) stays accepted as a legacy text.
const registeredTestopsTestWindowDocument = `query TestOpsTestWindow($orgId: String!, $input: TestOpsTestWindowInput!) {
  testopsTestWindow(orgId: $orgId, input: $input) {
    sinceDate
    untilDate
    coverage {
      completedRuns
      runsWithTests
      sharePct
      __typename
    }
    cases {
      passed
      failed
      skipped
      quarantined
      total
      __typename
    }
    passRatePct
    failureRatePct
    flakeRatePct
    filterEmptyReason
    reportCompleteness {
      reportRuns
      partialRuns
      unmarkedRuns
      unmeasuredDays
      __typename
    }
    __typename
  }
}`

// registeredTestopsTestWindowV2Document is the text of `testopsTestWindow` BEFORE the web selected `reportCompleteness`
// (testdata/wire_capture/testopstestwindow_v2_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web
// build still sending it keeps working while the new web rolls out.
const registeredTestopsTestWindowV2Document = `query TestOpsTestWindow($orgId: String!, $input: TestOpsTestWindowInput!) {
  testopsTestWindow(orgId: $orgId, input: $input) {
    sinceDate
    untilDate
    coverage {
      completedRuns
      runsWithTests
      sharePct
      __typename
    }
    cases {
      passed
      failed
      skipped
      quarantined
      total
      __typename
    }
    passRatePct
    failureRatePct
    flakeRatePct
    filterEmptyReason
    __typename
  }
}`

// registeredTestopsTestWindowV1Document is the text of `testopsTestWindow` BEFORE the web selected `filterEmptyReason` (CHAOS-13868;
// testdata/wire_capture/testopstestwindow_v1_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web build still sending it
// keeps working while the new web rolls out. Remove it with the cleanup ticket once no client sends it.
const registeredTestopsTestWindowV1Document = `query TestOpsTestWindow($orgId: String!, $input: TestOpsTestWindowInput!) {
  testopsTestWindow(orgId: $orgId, input: $input) {
    sinceDate
    untilDate
    coverage {
      completedRuns
      runsWithTests
      sharePct
      __typename
    }
    cases {
      passed
      failed
      skipped
      quarantined
      total
      __typename
    }
    passRatePct
    failureRatePct
    flakeRatePct
    __typename
  }
}`

// registeredTestopsRiskDocument is the registered document for the
// `testopsRisk` operation, the exact wire-form text a real web client
// sends (testdata/wire_capture/testopsrisk_captured.graphql).
// CHAOS-14387: it also selects `releaseConfidencePartial` and `releaseConfidenceUnknownFactors`, right after `releaseConfidence`: which
// factors the score stood on.
// CHAOS-14847: it also selects `testReportCompleteness`, right after `filterEmptyReason`: the partial and unmarked runs behind the test pass
// rate. The text before (V5) stays accepted as a legacy text.
const registeredTestopsRiskDocument = `query TestOpsRisk($orgId: String!, $input: TestOpsRiskInput!) {
  testopsRisk(orgId: $orgId, input: $input) {
    releaseConfidence
    releaseConfidencePartial
    releaseConfidenceUnknownFactors
    qualityDragHours
    pipelineStability
    timeseries {
      date
      riskScore
      __typename
    }
    qualityDragBreakdown {
      category
      hours
      __typename
    }
    qualityDragPartial
    quadrantData {
      id
      name
      pipelineSuccessRate
      testPassRate
      __typename
    }
    confidenceSpark {
      ts
      value
      __typename
    }
    confidenceDelta
    dragSpark {
      ts
      value
      __typename
    }
    dragDelta
    stabilitySpark {
      ts
      value
      __typename
    }
    stabilityDelta
    filterEmptyReason
    testReportCompleteness {
      reportRuns
      partialRuns
      unmarkedRuns
      unmeasuredDays
      __typename
    }
    __typename
  }
}`

// registeredTestopsRiskV5Document is the text of `testopsRisk` BEFORE the web selected `testReportCompleteness` (CHAOS-14847;
// testdata/wire_capture/testopsrisk_v5_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web build
// still sending it keeps working while the new web rolls out.
const registeredTestopsRiskV5Document = `query TestOpsRisk($orgId: String!, $input: TestOpsRiskInput!) {
  testopsRisk(orgId: $orgId, input: $input) {
    releaseConfidence
    releaseConfidencePartial
    releaseConfidenceUnknownFactors
    qualityDragHours
    pipelineStability
    timeseries {
      date
      riskScore
      __typename
    }
    qualityDragBreakdown {
      category
      hours
      __typename
    }
    qualityDragPartial
    quadrantData {
      id
      name
      pipelineSuccessRate
      testPassRate
      __typename
    }
    confidenceSpark {
      ts
      value
      __typename
    }
    confidenceDelta
    dragSpark {
      ts
      value
      __typename
    }
    dragDelta
    stabilitySpark {
      ts
      value
      __typename
    }
    stabilityDelta
    filterEmptyReason
    __typename
  }
}`

// registeredTestopsRiskV4Document is the text of `testopsRisk` BEFORE the web selected the release-confidence completeness fields
// (CHAOS-14387; testdata/wire_capture/testopsrisk_v4_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web build
// still sending it keeps working while the new web rolls out.
const registeredTestopsRiskV4Document = `query TestOpsRisk($orgId: String!, $input: TestOpsRiskInput!) {
  testopsRisk(orgId: $orgId, input: $input) {
    releaseConfidence
    qualityDragHours
    pipelineStability
    timeseries {
      date
      riskScore
      __typename
    }
    qualityDragBreakdown {
      category
      hours
      __typename
    }
    qualityDragPartial
    quadrantData {
      id
      name
      pipelineSuccessRate
      testPassRate
      __typename
    }
    confidenceSpark {
      ts
      value
      __typename
    }
    confidenceDelta
    dragSpark {
      ts
      value
      __typename
    }
    dragDelta
    stabilitySpark {
      ts
      value
      __typename
    }
    stabilityDelta
    filterEmptyReason
    __typename
  }
}`

// registeredTestopsRiskV3Document is the text of `testopsRisk` BEFORE the web selected `filterEmptyReason` (CHAOS-14502;
// testdata/wire_capture/testopsrisk_v3_captured.graphql). It stays a legacy text (see legacyDigestsByOperation) so a web build still sending it
// keeps working while the new web rolls out.
const registeredTestopsRiskV3Document = `query TestOpsRisk($orgId: String!, $input: TestOpsRiskInput!) {
  testopsRisk(orgId: $orgId, input: $input) {
    releaseConfidence
    qualityDragHours
    pipelineStability
    timeseries {
      date
      riskScore
      __typename
    }
    qualityDragBreakdown {
      category
      hours
      __typename
    }
    qualityDragPartial
    quadrantData {
      id
      name
      pipelineSuccessRate
      testPassRate
      __typename
    }
    confidenceSpark {
      ts
      value
      __typename
    }
    confidenceDelta
    dragSpark {
      ts
      value
      __typename
    }
    dragDelta
    stabilitySpark {
      ts
      value
      __typename
    }
    stabilityDelta
    __typename
  }
}`

// registeredTestopsRiskV2Document is the text testopsRisk accepted BEFORE it selected qualityDragPartial. It stays a legacy text
// (see legacyDigestsByOperation), so a web build still sending it keeps working while the new web rolls out.
const registeredTestopsRiskV2Document = `query TestOpsRisk($orgId: String!, $input: TestOpsRiskInput!) {
  testopsRisk(orgId: $orgId, input: $input) {
    releaseConfidence
    qualityDragHours
    pipelineStability
    timeseries {
      date
      riskScore
      __typename
    }
    qualityDragBreakdown {
      category
      hours
      __typename
    }
    quadrantData {
      id
      name
      pipelineSuccessRate
      testPassRate
      __typename
    }
    confidenceSpark {
      ts
      value
      __typename
    }
    confidenceDelta
    dragSpark {
      ts
      value
      __typename
    }
    dragDelta
    stabilitySpark {
      ts
      value
      __typename
    }
    stabilityDelta
    __typename
  }
}`

// registeredTestopsRiskV1Document is the text testopsRisk accepted BEFORE it selected the CHAOS-8954 name fields. It stays a
// legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the new web rolls
// out; the operation's ONE current document is registeredTestopsRiskDocument above.
const registeredTestopsRiskV1Document = `query TestOpsRisk($orgId: String!, $input: TestOpsRiskInput!) {
  testopsRisk(orgId: $orgId, input: $input) {
    releaseConfidence
    qualityDragHours
    pipelineStability
    timeseries {
      date
      riskScore
      __typename
    }
    qualityDragBreakdown {
      category
      hours
      __typename
    }
    quadrantData {
      id
      pipelineSuccessRate
      testPassRate
      __typename
    }
    confidenceSpark {
      ts
      value
      __typename
    }
    confidenceDelta
    dragSpark {
      ts
      value
      __typename
    }
    dragDelta
    stabilitySpark {
      ts
      value
      __typename
    }
    stabilityDelta
    __typename
  }
}`

// registeredBusFactorDocument is the registered document for the
// `busFactor` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/busfactor_captured.graphql).
const registeredBusFactorDocument = `query BusFactor($orgId: String!, $scope: BusFactorScopeInput = null) {
  busFactor(orgId: $orgId, scope: $scope) {
    orgId
    scope {
      repoId
      teamId
      __typename
    }
    value
    evidenceSampleCount
    topMaintainers {
      author
      sharePercent
      __typename
    }
    repos {
      repoId
      repoName
      value
      evidenceSampleCount
      topMaintainers {
        author
        sharePercent
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredAiImpactSummaryDocument is the registered document for the
// `aiImpactSummary` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aiimpactsummary_captured.graphql).
const registeredAiImpactSummaryDocument = `query AIImpactSummary($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput) {
  aiImpactSummary(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    totalPrs
    aiAssistedPrs
    agentCreatedPrs
    humanPrs
    unknownPrs
    aiAssistedPrRatio
    dataAvailable
    computedAt
    byBucket {
      bucket
      prsTotal
      prsMerged
      aiAssistedPrRatio
      agentCreatedPrCount
      cycleTimeAvgHours
      aiCycleTimeDeltaHours
      aiReviewAmplification
      reworkDragRate
      revertRate
      incidentDragRate
      testGapRate
      leverage {
        prsComponent
        cycleTimeComponent
        reviewComponent
        reworkComponent
        testComponent
        incidentComponent
        __typename
      }
      __typename
    }
    daily {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      changesRequestedPerPr
      reworkPrs
      reworkRate
      revertPrs
      revertRate
      incidentsCount
      incidentRate
      testGapPrs
      testGapRate
      day
      __typename
    }
    repoBreakdown {
      scopeId
      scopeLabel
      aiPrsTotal
      aiAssistedPrRatio
      reworkRateDelta
      __typename
    }
    teamBreakdown {
      scopeId
      scopeLabel
      aiPrsTotal
      aiAssistedPrRatio
      reworkRateDelta
      __typename
    }
    __typename
  }
}`

// registeredAiComparisonDocument is the registered document for the
// `aiComparison` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aicomparison_captured.graphql).
const registeredAiComparisonDocument = `query AIComparison($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput) {
  aiComparison(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    dataAvailable
    aiSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    baselineSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    delta {
      cycleTimeDeltaHours
      reviewsPerPrDelta
      reworkRateDelta
      revertRateDelta
      testGapRateDelta
      incidentRateDelta
      __typename
    }
    __typename
  }
}`

// registeredAiReviewLoadV1Document is the text of `aiReviewLoad` BEFORE the trend asked for `daily.day` (CHAOS-14638):
// a web build still on the old text keeps working while the new one rolls out. Listed in legacyDigestsByOperation;
// remove it with the cleanup ticket once no client sends it (testdata/wire_capture/aireviewload_v1_captured.graphql).
const registeredAiReviewLoadV1Document = `query AIReviewLoad($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput) {
  aiReviewLoad(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    dataAvailable
    byBucket {
      bucket
      prsTotal
      reviewsTotal
      reviewsPerPr
      changesRequestedPerPr
      reviewAmplification
      postFirstReviewPushesCount
      postFirstReviewPushesPerPr
      pickupLatencyHours
      reviewCommentsPerLoc
      __typename
    }
    daily {
      bucket
      prsTotal
      reviewsTotal
      reviewsPerPr
      changesRequestedPerPr
      reviewAmplification
      postFirstReviewPushesCount
      postFirstReviewPushesPerPr
      pickupLatencyHours
      reviewCommentsPerLoc
      __typename
    }
    reviewerConcentration {
      dataAvailable
      reviewerCount
      reviewerGini
      __typename
    }
    missingStates {
      key
      title
      guidance
      __typename
    }
    __typename
  }
  aiComparison(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    dataAvailable
    aiSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    baselineSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    delta {
      cycleTimeDeltaHours
      reviewsPerPrDelta
      reworkRateDelta
      revertRateDelta
      testGapRateDelta
      incidentRateDelta
      __typename
    }
    __typename
  }
}`

// registeredAiReviewLoadDocument is the registered document for the
// `aiReviewLoad` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aireviewload_captured.graphql); it selects `daily.day` (CHAOS-14638).
const registeredAiReviewLoadDocument = `query AIReviewLoad($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput) {
  aiReviewLoad(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    dataAvailable
    byBucket {
      bucket
      prsTotal
      reviewsTotal
      reviewsPerPr
      changesRequestedPerPr
      reviewAmplification
      postFirstReviewPushesCount
      postFirstReviewPushesPerPr
      pickupLatencyHours
      reviewCommentsPerLoc
      __typename
    }
    daily {
      bucket
      prsTotal
      reviewsTotal
      reviewsPerPr
      changesRequestedPerPr
      reviewAmplification
      postFirstReviewPushesCount
      postFirstReviewPushesPerPr
      pickupLatencyHours
      reviewCommentsPerLoc
      day
      __typename
    }
    reviewerConcentration {
      dataAvailable
      reviewerCount
      reviewerGini
      __typename
    }
    missingStates {
      key
      title
      guidance
      __typename
    }
    __typename
  }
  aiComparison(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    dataAvailable
    aiSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    baselineSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    delta {
      cycleTimeDeltaHours
      reviewsPerPrDelta
      reworkRateDelta
      revertRateDelta
      testGapRateDelta
      incidentRateDelta
      __typename
    }
    __typename
  }
}`

// registeredAiOpportunitiesDocument is the registered document for the
// `aiOpportunities` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aiopportunities_captured.graphql).
const registeredAiOpportunitiesDocument = `query AIOpportunities($orgId: String!, $scope: AIScopeInput, $limit: Int! = 5) {
  aiOpportunities(orgId: $orgId, scope: $scope, limit: $limit) {
    orgId
    detectorReady
    recommendations {
      opportunityId
      kind
      repoId
      repoName
      teamId
      teamName
      title
      rationale
      score
      evidenceRefs
      workGraphDrilldowns {
        rootType
        rootId
        label
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredAiOpportunitiesV1Document is the text of `aiOpportunities` BEFORE the AI opportunity list asked for the served repository and team names (CHAOS-8114).
// It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the
// new one rolls out; the operation's ONE current document is registeredAiOpportunitiesDocument above. Remove it
// with the cleanup ticket once no client sends it (testdata/wire_capture/aiopportunities_v1_captured.graphql).
const registeredAiOpportunitiesV1Document = `query AIOpportunities($orgId: String!, $scope: AIScopeInput, $limit: Int! = 5) {
  aiOpportunities(orgId: $orgId, scope: $scope, limit: $limit) {
    orgId
    detectorReady
    recommendations {
      opportunityId
      kind
      repoId
      teamId
      title
      rationale
      score
      evidenceRefs
      workGraphDrilldowns {
        rootType
        rootId
        label
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredImproveOpportunitiesDocument is the registered document for the
// `improveOpportunities` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/improveopportunities_captured.graphql).
const registeredImproveOpportunitiesDocument = `query ImproveOpportunities($scope: AIScopeInput, $limit: Int! = 10, $windowDays: Int! = 30) {
  improveOpportunities(scope: $scope, limit: $limit, windowDays: $windowDays) {
    orgId
    detectorReady
    totalCount
    opportunities {
      opportunityId
      kind
      entityType
      entityId
      title
      rationale
      score
      severity
      evidenceRefs
      recommendedAction
      value
      threshold
      unit
      thresholdDirection
      entityDisplayName
      __typename
    }
    __typename
  }
}`

// registeredImproveOpportunitiesV2Document is the text improveOpportunities accepted BEFORE it selected the CHAOS-8954 name fields. It stays a
// legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the new web rolls
// out; the operation's ONE current document is registeredImproveOpportunitiesDocument above.
const registeredImproveOpportunitiesV2Document = `query ImproveOpportunities($scope: AIScopeInput, $limit: Int! = 10, $windowDays: Int! = 30) {
  improveOpportunities(scope: $scope, limit: $limit, windowDays: $windowDays) {
    orgId
    detectorReady
    totalCount
    opportunities {
      opportunityId
      kind
      entityType
      entityId
      title
      rationale
      score
      severity
      evidenceRefs
      recommendedAction
      value
      threshold
      unit
      thresholdDirection
      __typename
    }
    __typename
  }
}`

// registeredImproveOpportunitiesV1Document is the text of `improveOpportunities` BEFORE the Automations table asked
// for `value`, `threshold`, `unit` and `thresholdDirection` (CHAOS-8537; the web half is CHAOS-8500; the fields are CHAOS-7626). It stays a
// legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the new one rolls
// out; the operation's ONE current document is registeredImproveOpportunitiesDocument above. Remove it with the
// cleanup ticket once no client sends it (testdata/wire_capture/improveopportunities_v1_captured.graphql).
const registeredImproveOpportunitiesV1Document = `query ImproveOpportunities($scope: AIScopeInput, $limit: Int! = 10, $windowDays: Int! = 30) {
  improveOpportunities(scope: $scope, limit: $limit, windowDays: $windowDays) {
    orgId
    detectorReady
    totalCount
    opportunities {
      opportunityId
      kind
      entityType
      entityId
      title
      rationale
      score
      severity
      evidenceRefs
      recommendedAction
      __typename
    }
    __typename
  }
}`

// registeredAiGovernanceSummaryDocument is the registered document for the
// `aiGovernanceSummary` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aigovernancesummary_captured.graphql).
const registeredAiGovernanceSummaryDocument = `query AIGovernanceSummary($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput, $violationLimit: Int! = 50) {
  aiGovernanceSummary(
    orgId: $orgId
    dateRange: $dateRange
    scope: $scope
    violationLimit: $violationLimit
  ) {
    orgId
    startDate
    endDate
    dataAvailable
    recentViolations {
      ruleId
      severity
      subjectType
      subjectId
      teamId
      repoId
      observedAt
      evidence
      repoName
      teamName
      subjectTitle
      ruleName
      __typename
    }
    __typename
  }
}`

// registeredAiGovernanceSummaryV1Document is the text aiGovernanceSummary accepted BEFORE it selected the CHAOS-8954 name fields. It stays a
// legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the new web rolls
// out; the operation's ONE current document is registeredAiGovernanceSummaryDocument above.
const registeredAiGovernanceSummaryV1Document = `query AIGovernanceSummary($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput, $violationLimit: Int! = 50) {
  aiGovernanceSummary(
    orgId: $orgId
    dateRange: $dateRange
    scope: $scope
    violationLimit: $violationLimit
  ) {
    orgId
    startDate
    endDate
    dataAvailable
    recentViolations {
      ruleId
      severity
      subjectType
      subjectId
      teamId
      repoId
      observedAt
      evidence
      __typename
    }
    __typename
  }
}`

// registeredAiWorkflowDrilldownDocument is the registered document for the
// `aiWorkflowDrilldown` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aiworkflowdrilldown_captured.graphql).
const registeredAiWorkflowDrilldownDocument = `query AIWorkflowDrilldown($orgId: String!, $rootType: AIWorkflowRootTypeInput!, $rootId: String!, $depth: Int! = 3, $limit: Int! = 100) {
  aiWorkflowDrilldown(
    orgId: $orgId
    rootType: $rootType
    rootId: $rootId
    depth: $depth
    limit: $limit
  ) {
    orgId
    rootType
    rootId
    partial
    dataAvailable
    nodes {
      nodeType
      nodeId
      displayName
      nameExpected
      __typename
    }
    edges {
      edgeId
      sourceType
      sourceId
      targetType
      targetId
      edgeType
      confidence
      source
      evidence
      provider
      repoId
      __typename
    }
    __typename
  }
}`

// registeredAiWorkflowDrilldownV1Document is the text of `aiWorkflowDrilldown` BEFORE the AI evidence rows asked for the served node names and whether a node type carries a name (CHAOS-8113).
// It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the
// new one rolls out; the operation's ONE current document is registeredAiWorkflowDrilldownDocument above. Remove it
// with the cleanup ticket once no client sends it (testdata/wire_capture/aiworkflowdrilldown_v1_captured.graphql).
const registeredAiWorkflowDrilldownV1Document = `query AIWorkflowDrilldown($orgId: String!, $rootType: AIWorkflowRootTypeInput!, $rootId: String!, $depth: Int! = 3, $limit: Int! = 100) {
  aiWorkflowDrilldown(
    orgId: $orgId
    rootType: $rootType
    rootId: $rootId
    depth: $depth
    limit: $limit
  ) {
    orgId
    rootType
    rootId
    partial
    dataAvailable
    nodes {
      nodeType
      nodeId
      __typename
    }
    edges {
      edgeId
      sourceType
      sourceId
      targetType
      targetId
      edgeType
      confidence
      source
      evidence
      provider
      repoId
      __typename
    }
    __typename
  }
}`

// registeredAiRiskBreakdownDocument is the registered document for the
// `aiRiskBreakdown` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/airiskbreakdown_captured.graphql).
const registeredAiRiskBreakdownDocument = `query AIRiskBreakdown($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput) {
  aiRiskBreakdown(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    dataAvailable
    byBucket {
      bucket
      prsTotal
      reworkPrs
      reworkRate
      revertPrs
      revertRate
      testGapPrs
      testGapRate
      incidentsCount
      incidentRate
      __typename
    }
    hotspotOverlap {
      bucket
      prsTotal
      prsTouchingHotspots
      hotspotOverlapRate
      avgHotspotRiskScore
      __typename
    }
    complexityOverlap {
      bucket
      prsTotal
      prsTouchingHighComplexity
      complexityOverlapRate
      __typename
    }
    missingStates {
      key
      title
      guidance
      __typename
    }
    __typename
  }
  aiComparison(orgId: $orgId, dateRange: $dateRange, scope: $scope) {
    orgId
    startDate
    endDate
    dataAvailable
    aiSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    baselineSide {
      bucket
      prsTotal
      prsMerged
      cycleTimeAvgHours
      reviewsPerPr
      reworkRate
      revertRate
      testGapRate
      incidentRate
      __typename
    }
    delta {
      cycleTimeDeltaHours
      reviewsPerPrDelta
      reworkRateDelta
      revertRateDelta
      testGapRateDelta
      incidentRateDelta
      __typename
    }
    __typename
  }
}`

// registeredAiAttributedPrsDocument is the registered document for the
// `aiAttributedPrs` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aiattributedprs_captured.graphql).
const registeredAiAttributedPrsDocument = `query AIAttributedPrs($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIScopeInput, $limit: Int! = 50, $offset: Int! = 0) {
  aiAttributedPrs(
    orgId: $orgId
    dateRange: $dateRange
    scope: $scope
    limit: $limit
    offset: $offset
  ) {
    orgId
    startDate
    endDate
    total
    hasMore
    dataAvailable
    rows {
      repoId
      repoName
      number
      title
      kind
      workType
      teamId
      mergedAt
      __typename
    }
    __typename
  }
}`

// registeredAiAttributionOverviewDocument is the registered document for the
// `aiAttributionOverview` operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/aiattributionoverview_captured.graphql).
const registeredAiAttributionOverviewDocument = `query AIAttributionOverview($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIAttributionScopeInput, $limit: Int! = 50, $offset: Int! = 0) {
  aiAttributionOverview(
    orgId: $orgId
    dateRange: $dateRange
    scope: $scope
    limit: $limit
    offset: $offset
  ) {
    orgId
    startDate
    endDate
    mix {
      kind
      count
      share
      __typename
    }
    totalAttributed
    hasMore
    dataAvailable
    rows {
      subjectType
      subjectId
      repoId
      provider
      kind
      source
      confidence
      actor
      evidence
      observedAt
      teamId
      repoName
      teamName
      subjectTitle
      __typename
    }
    __typename
  }
}`

// registeredAiAttributionOverviewV1Document is the text aiAttributionOverview accepted BEFORE it selected the CHAOS-8954 name fields. It stays a
// legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the new web rolls
// out; the operation's ONE current document is registeredAiAttributionOverviewDocument above.
const registeredAiAttributionOverviewV1Document = `query AIAttributionOverview($orgId: String!, $dateRange: AIDateRangeInput!, $scope: AIAttributionScopeInput, $limit: Int! = 50, $offset: Int! = 0) {
  aiAttributionOverview(
    orgId: $orgId
    dateRange: $dateRange
    scope: $scope
    limit: $limit
    offset: $offset
  ) {
    orgId
    startDate
    endDate
    mix {
      kind
      count
      share
      __typename
    }
    totalAttributed
    hasMore
    dataAvailable
    rows {
      subjectType
      subjectId
      repoId
      provider
      kind
      source
      confidence
      actor
      evidence
      observedAt
      teamId
      __typename
    }
    __typename
  }
}`

// registeredSavedReportsDocument is the registered document for the `savedReports`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/saved_reports_captured.graphql).
const registeredSavedReportsDocument = `query savedReports($orgId: String!, $limit: Int, $offset: Int) {
  savedReports(orgId: $orgId, limit: $limit, offset: $offset) {
    items {
      id
      orgId
      name
      description
      reportPlan
      isTemplate
      isActive
      lastRunAt
      lastRunStatus
      createdAt
      updatedAt
      __typename
    }
    total
    __typename
  }
}`

// registeredSavedReportDocument is the registered document for the `savedReport`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/saved_report_captured.graphql).
const registeredSavedReportDocument = `query savedReport($orgId: String!, $reportId: String!) {
  savedReport(orgId: $orgId, reportId: $reportId) {
    id
    orgId
    name
    description
    reportPlan
    isTemplate
    templateSourceId
    parameters
    scheduleId
    isActive
    lastRunAt
    lastRunStatus
    createdAt
    updatedAt
    createdBy
    __typename
  }
}`

// registeredReportRunsDocument is the registered document for the `reportRuns`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/report_runs_captured.graphql).
const registeredReportRunsDocument = `query reportRuns($orgId: String!, $reportId: String!, $limit: Int) {
  reportRuns(orgId: $orgId, reportId: $reportId, limit: $limit) {
    items {
      id
      reportId
      status
      startedAt
      completedAt
      durationSeconds
      renderedMarkdown
      artifactUrl
      provenanceRecords
      error
      triggeredBy
      createdAt
      __typename
    }
    total
    __typename
  }
}`

// The saved-report mutation documents, the exact wire-form text a real web
// client sends (testdata/wire_capture/*_saved_report_captured.graphql and
// trigger_report_captured.graphql), produced by the pinned @urql/core the way the
// web repo's graphql-wire-parity check reproduces it.
const registeredCreateSavedReportDocument = `mutation createSavedReport($orgId: String!, $input: CreateSavedReportInput!) {
  createSavedReport(orgId: $orgId, input: $input) {
    id
    orgId
    name
    description
    reportPlan
    isTemplate
    isActive
    createdAt
    updatedAt
    __typename
  }
}`

const registeredUpdateSavedReportDocument = `mutation updateSavedReport($orgId: String!, $reportId: String!, $input: UpdateSavedReportInput!) {
  updateSavedReport(orgId: $orgId, reportId: $reportId, input: $input) {
    id
    orgId
    name
    description
    reportPlan
    isTemplate
    parameters
    scheduleId
    isActive
    lastRunAt
    lastRunStatus
    createdAt
    updatedAt
    __typename
  }
}`

const registeredCloneSavedReportDocument = `mutation cloneSavedReport($orgId: String!, $input: CloneSavedReportInput!) {
  cloneSavedReport(orgId: $orgId, input: $input) {
    id
    orgId
    name
    description
    isActive
    createdAt
    updatedAt
    __typename
  }
}`

const registeredDeleteSavedReportDocument = `mutation deleteSavedReport($orgId: String!, $reportId: String!) {
  deleteSavedReport(orgId: $orgId, reportId: $reportId)
}`

const registeredTriggerReportDocument = `mutation triggerReport($orgId: String!, $reportId: String!) {
  triggerReport(orgId: $orgId, reportId: $reportId) {
    id
    reportId
    status
    startedAt
    triggeredBy
    __typename
  }
}`

// registeredSecurityOverviewDocument is the registered document for the
// `securityOverview` operation, the exact wire-form text a real web client
// sends (testdata/wire_capture/securityoverview_captured.graphql).
const registeredSecurityOverviewDocument = `query SecurityOverview($orgId: String!, $filters: SecurityAlertFilterInput) {
  securityOverview(orgId: $orgId, filters: $filters) {
    kpis {
      openTotal
      critical
      high
      meanDaysToFix30d
      openDelta30d
      __typename
    }
    severityBreakdown {
      severity
      count
      __typename
    }
    topRepos {
      repoId
      repoName
      repoUrl
      count
      __typename
    }
    trend {
      day
      opened
      fixed
      __typename
    }
    __typename
  }
}`

// registeredSecurityAlertsDocument is the registered document for the
// `securityAlerts` operation, the exact wire-form text a real web client
// sends (testdata/wire_capture/securityalerts_captured.graphql).
const registeredSecurityAlertsDocument = `query SecurityAlerts($orgId: String!, $filters: SecurityAlertFilterInput, $pagination: SecurityPaginationInput) {
  securityAlerts(orgId: $orgId, filters: $filters, pagination: $pagination) {
    edges {
      node {
        alertId
        repoId
        repoName
        repoUrl
        source
        severity
        state
        packageName
        cveId
        url
        title
        description
        createdAt
        fixedAt
        dismissedAt
        __typename
      }
      cursor
      __typename
    }
    totalCount
    pageInfo {
      hasNextPage
      hasPreviousPage
      startCursor
      endCursor
      __typename
    }
    __typename
  }
}`

// registeredPrDetailDocument is CHAOS-4991's registered document for the
// `pr` operation -- the PR detail view (core row, reviews, commits,
// linkedIssues). CHAOS-4980 wired the linkedIssues sub-field and the
// nil-for-unknown existence check only, and pr_operation_not_registered_test.go
// (removed by this change) asserted `pr` must stay UNREGISTERED until the
// rest of the port landed -- see workgraph.ResolveLinkedIssues's own doc
// comment for that history. CHAOS-4991 completes the port
// (workgraph.FetchPRCoreRow/ResolveReviews/ResolveCommits, wired into
// schema.resolvers.go's Pr resolver) and registers the document here,
// satisfying that guard's condition.
//
// REGISTRATION SERVES THE DOCUMENT (CHAOS-8702; see registeredInvestmentBreakdownDocument's doc comment): the catalog
// switch serves it on /query and on /query/proof, the measurement-only plane (CHAOS-5425).
//
// Same "registered documents only" contract, same "sourced from the real
// client file, not reconstructed" discipline as every const above: this
// is the urql WIRE FORM, not the source text in
// web/src/lib/graphql/queries.ts (PR_DETAIL_QUERY, queries.ts:94-138,
// operation name "PrDetail", variables `$orgId: String!` and `$id: ID!`).
// Verified by IMPORTING the web repo's own, live, pinned tooling --
// scripts/graphql-wire-parity.ts's exported `wireForm()`, the SAME
// function that repo's own CI parity gate calls -- rather than a
// hand-reflowed guess: `wireForm(PR_DETAIL_QUERY)` was invoked directly
// (via `tsx`, resolving `@urql/core` from the web repo's own
// node_modules) and its sha256(strings.TrimSpace(...)) digest recorded
// alongside the byte-exact captured text under
// testdata/wire_capture/pr_captured.graphql -- see that file and
// query_route_wire_capture_test.go's
// TestRegisteredPrDetailDocument_MatchesCapturedWireFixture, which
// asserts this const's digest against that fixture independently of this
// comment's own claim.
const registeredPrDetailDocument = `query PrDetail($orgId: String!, $id: ID!) {
  pr(orgId: $orgId, id: $id) {
    id
    orgId
    repoId
    repoName
    number
    title
    body
    state
    authorName
    authorEmail
    createdAt
    mergedAt
    closedAt
    headBranch
    baseBranch
    additions
    deletions
    changedFiles
    firstReviewAt
    firstCommentAt
    changesRequestedCount
    reviewsCount
    commentsCount
    reviews {
      reviewId
      reviewer
      state
      submittedAt
      __typename
    }
    commits {
      hash
      message
      authorName
      authorEmail
      authorWhen
      confidence
      provenance
      evidence
      __typename
    }
    linkedIssues {
      workItemId
      confidence
      provenance
      evidence
      __typename
    }
    __typename
  }
}`

// registeredCatalogValuesDocument is the registered document for the
// filter-dropdown read of the `catalog` operation: the distinct values of
// one dimension for the authorized org. It is the urql WIRE FORM of the
// web client's CatalogValues query (`$orgId: String!`,
// `$dimension: DimensionInput!`), captured under
// testdata/wire_capture/catalog_values_captured.graphql and asserted equal
// by TestRegisteredCatalogDocuments_MatchCapturedWireFixtures.
//
// Registration serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredCatalogValuesDocument = `query CatalogValues($orgId: String!, $dimension: DimensionInput!) {
  catalog(orgId: $orgId, dimension: $dimension) {
    values {
      value
      count
      __typename
    }
    __typename
  }
}`

// registeredAcrRepositoryScopesDocument is the registered document for the
// repository-scope read the agent-context runtime performs: `catalog` with
// the REPO dimension fixed in the document text. It is a separate operation
// from registeredCatalogValuesDocument because each registered document
// carries its own digest and routing row. Wire form captured under
// testdata/wire_capture/acr_repository_scopes_captured.graphql.
const registeredAcrRepositoryScopesDocument = `query ACRRepositoryScopes($orgId: String!) {
  catalog(orgId: $orgId, dimension: REPO) {
    values {
      value
      count
      __typename
    }
    __typename
  }
}`

// registeredConnectorsDataHealthDocument is the registered document for the connector-health read on the data-health connectors page: the
// urql wire form of the web client's query, captured under
// testdata/wire_capture/data_health_connectors_captured.graphql and asserted equal by
// TestRegisteredDataHealthDocuments_MatchCapturedWireFixtures. Registration
// serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredConnectorsDataHealthDocument = `query GetConnectorsDataHealth {
  dataHealth {
    connectors {
      provider
      scope
      lastSyncAt
      rowsIngested
      lastFailure {
        occurredAt
        message
        stage
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredConnectorsDataHealthV1Document is the text the operation accepted BEFORE the CHAOS-14645 web build omitted the team (the document took a required
// `team` variable). It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working.
const registeredConnectorsDataHealthV1Document = `query GetConnectorsDataHealth($teamId: ID!) {
  dataHealth(team: $teamId) {
    connectors {
      provider
      scope
      lastSyncAt
      rowsIngested
      lastFailure {
        occurredAt
        message
        stage
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredDataHealthIdentityDocument is the registered document for the identity-mapping read on the data-health identity page: the
// urql wire form of the web client's query, captured under
// testdata/wire_capture/data_health_identity_captured.graphql and asserted equal by
// TestRegisteredDataHealthDocuments_MatchCapturedWireFixtures. Registration
// serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredDataHealthIdentityDocument = `query DataHealthIdentity {
  dataHealth {
    identityMapping {
      unmappedCount
      unmappedIdentities {
        provider
        email
        displayName
        observedCount
        __typename
      }
      suggestedAliases {
        unmappedIdentity {
          provider
          email
          displayName
          __typename
        }
        suggestedCanonicalId
        suggestedCanonicalName
        confidence
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredDataHealthIdentityV2Document is the text the operation accepted BEFORE the CHAOS-14645 web build omitted the team (the document took a required
// `team` variable). It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working.
const registeredDataHealthIdentityV2Document = `query DataHealthIdentity($team: ID!) {
  dataHealth(team: $team) {
    identityMapping {
      unmappedCount
      unmappedIdentities {
        provider
        email
        displayName
        observedCount
        __typename
      }
      suggestedAliases {
        unmappedIdentity {
          provider
          email
          displayName
          __typename
        }
        suggestedCanonicalId
        suggestedCanonicalName
        confidence
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredDataHealthIdentityV1Document is the text dataHealthIdentity accepted BEFORE it selected the CHAOS-8954 name fields. It stays a
// legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working while the new web rolls
// out; the operation's ONE current document is registeredDataHealthIdentityDocument above.
const registeredDataHealthIdentityV1Document = `query DataHealthIdentity($team: ID!) {
  dataHealth(team: $team) {
    identityMapping {
      unmappedCount
      unmappedIdentities {
        provider
        email
        displayName
        observedCount
        __typename
      }
      suggestedAliases {
        unmappedIdentity {
          provider
          email
          displayName
          __typename
        }
        suggestedCanonicalId
        confidence
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredMetricLineageDocument is the registered document for the metric-lineage read the data-health popover issues with the team omitted: the
// urql wire form of the web client's query, captured under
// testdata/wire_capture/data_health_metric_lineage_captured.graphql and asserted equal by
// TestRegisteredDataHealthDocuments_MatchCapturedWireFixtures. Registration
// serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredMetricLineageDocument = `query MetricLineage($metricId: ID!) {
  dataHealth {
    metricLineage(metricId: $metricId) {
      metricId
      sourceTables
      computeWindow {
        kind
        durationDays
        __typename
      }
      computedAt
      rowCount
      __typename
    }
    __typename
  }
}`

// registeredMetricLineageV1Document is the text the operation accepted BEFORE the CHAOS-14645 web build omitted the team (the document took a required
// `team` variable). It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working.
const registeredMetricLineageV1Document = `query MetricLineage($metricId: ID!) {
  dataHealth(team: 
"ALL") {
    metricLineage(metricId: $metricId) {
      metricId
      sourceTables
      computeWindow {
        kind
        durationDays
        __typename
      }
      computedAt
      rowCount
      __typename
    }
    __typename
  }
}`

// registeredMappingCoverageHealthDocument is the registered document for the mapping-coverage read on the data-health mapping page: the
// urql wire form of the web client's query, captured under
// testdata/wire_capture/data_health_mapping_coverage_captured.graphql and asserted equal by
// TestRegisteredDataHealthDocuments_MatchCapturedWireFixtures. Registration
// serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredMappingCoverageHealthDocument = `query GetMappingCoverageHealth {
  dataHealth {
    mappingCoverage {
      deployments {
        totalRepos
        coveredRepos
        coveragePct
        __typename
      }
      workItems {
        totalRepos
        coveredRepos
        coveragePct
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredMappingCoverageHealthV1Document is the text the operation accepted BEFORE the CHAOS-14645 web build omitted the team (the document took a required
// `team` variable). It stays a legacy text (see legacyDigestsByOperation), so a web build still sending it keeps working.
const registeredMappingCoverageHealthV1Document = `query GetMappingCoverageHealth($teamId: ID!) {
  dataHealth(team: $teamId) {
    mappingCoverage {
      deployments {
        totalRepos
        coveredRepos
        coveragePct
        __typename
      }
      workItems {
        totalRepos
        coveredRepos
        coveragePct
        __typename
      }
      __typename
    }
    __typename
  }
}`

// registeredExperimentsDocument is the registered document for the experiments read on the improve experiments page: the
// urql wire form of the web client's query, captured under
// testdata/wire_capture/experiments_captured.graphql and asserted equal by
// TestRegisteredExperimentsDocument_MatchesCapturedWireFixture. Registration
// serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredExperimentsDocument = `query Experiments($orgId: String!, $filters: FilterInput) {
  experiments(orgId: $orgId, filters: $filters) {
    items {
      id
      opportunityId
      hypothesis
      metric
      owner
      stopCondition
      status
      startDate
      stopDate
      outcome
      __typename
    }
    derivedFromOpportunities
    __typename
  }
}`

// registeredProductTelemetryDashboardDocument is the registered document for the per-org product telemetry dashboard read: the
// urql wire form of the web client's query, captured under
// testdata/wire_capture/product_telemetry_dashboard_captured.graphql and asserted equal by
// TestRegisteredProductTelemetryDocuments_MatchCapturedWireFixtures. Registration
// serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredProductTelemetryDashboardDocument = `query ProductTelemetryDashboard($orgId: String!, $input: ProductTelemetryDashboardInput!) {
  productTelemetryDashboard(orgId: $orgId, input: $input) {
    dailyActiveUsers {
      day
      activeAnonymousUsers
      __typename
    }
    topRoutes {
      routePattern
      events
      sessions
      anonymousUsers
      __typename
    }
    featureViews {
      feature
      surface
      views
      anonymousUsers
      __typename
    }
    filterChanges {
      view
      filterKey
      changes
      avgValueCount
      __typename
    }
    chartInteractions {
      chart
      action
      surface
      interactions
      sessions
      __typename
    }
    clientErrors {
      routePattern
      boundary
      errorClass
      errors
      affectedAnonymousUsers
      __typename
    }
    sessionSummary {
      p50DurationMs
      p75DurationMs
      p90DurationMs
      p95DurationMs
      avgPagesViewed
      avgInteractions
      __typename
    }
    __typename
  }
}`

// registeredProductTelemetryPlatformDashboardDocument is the registered document for the cross-org platform product telemetry dashboard read: the
// urql wire form of the web client's query, captured under
// testdata/wire_capture/product_telemetry_platform_dashboard_captured.graphql and asserted equal by
// TestRegisteredProductTelemetryDocuments_MatchCapturedWireFixtures. Registration
// serves it: the catalog switch reads no routing row (CHAOS-8702).
const registeredProductTelemetryPlatformDashboardDocument = `query ProductTelemetryPlatformDashboard($input: ProductTelemetryDashboardInput!) {
  productTelemetryPlatformDashboard(input: $input) {
    totals {
      activeOrgs
      anonymousUsers
      sessions
      events
      __typename
    }
    dailyActiveUsers {
      day
      activeAnonymousUsers
      __typename
    }
    topRoutes {
      routePattern
      events
      sessions
      anonymousUsers
      __typename
    }
    featureViews {
      feature
      surface
      views
      anonymousUsers
      __typename
    }
    filterChanges {
      view
      filterKey
      changes
      avgValueCount
      __typename
    }
    chartInteractions {
      chart
      action
      surface
      interactions
      sessions
      __typename
    }
    clientErrors {
      routePattern
      boundary
      errorClass
      errors
      affectedAnonymousUsers
      __typename
    }
    sessionSummary {
      p50DurationMs
      p75DurationMs
      p90DurationMs
      p95DurationMs
      avgPagesViewed
      avgInteractions
      __typename
    }
    topOrgs {
      orgIdHash
      events
      sessions
      anonymousUsers
      orgId
      orgName
      orgSlug
      __typename
    }
    __typename
  }
}`

// registeredWorkItemTeamAttributionsDocument is the registered document
// for the `workItemTeamAttributions` operation (CHAOS-7066). Not a
// captured real web query -- same CHAOS-7042/7065 precedent: no web
// caller today, so this is hand-written against the published SDL,
// selecting every field model.WorkItemTeamAttribution carries.
const registeredWorkItemTeamAttributionsDocument = `query WorkItemTeamAttributions($orgId: String!, $workItemIds: [String!], $teamId: String) {
  workItemTeamAttributions(
    orgId: $orgId
    workItemIds: $workItemIds
    teamId: $teamId
  ) {
    workItemId
    provider
    teamId
    teamName
    source
    confidence
    isPrimary
    evidence
    __typename
  }
}`

// registeredRecommendationsDocument is the registered document for the
// `recommendations` operation (CHAOS-7065). Not a captured real web
// query -- like `home` (CHAOS-7042), the web consumer is a separate,
// not-yet-built ticket (CHAOS-7068), so this document is hand-written
// against the published SDL, selecting every field model.Recommendation
// carries. It exists to prove the field is reachable and correctly
// shaped, not to certify a live wire-parity comparison against a real
// caller's exact selection set -- that certification is CHAOS-7068's
// job, against its own real query, same sequencing as CHAOS-7070/7064.
const registeredRecommendationsDocument = `query Recommendations($orgId: String!, $team: ID!, $window: WindowInput!) {
  recommendations(orgId: $orgId, team: $team, window: $window) {
    ruleId
    teamId
    orgId
    computedAt
    windowStart
    windowEnd
    severity
    title
    rationale
    successCriterion
    evidence {
      teamId
      metricTable
      windowStart
      windowEnd
      field
      value
      __typename
    }
    __typename
  }
}`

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
	// digestByOperation is this route's registered-document inventory:
	// operation name -> the sha256 digest of that operation's registered
	// document text. CHAOS-4369 Wave 3 generalizes what Wave 1/2 hardcoded
	// as two named locals (featureFlagsDigest, reviewEdgesDigest) into a
	// map keyed by operation name, so a later wave adding a further
	// operation extends this map rather than threading another positional
	// parameter through newQueryHandler/operationForDocument.
	// NOTE (CHAOS-4538): "investmentBreakdown"/"investmentFull" below are
	// this route's OWN internal Mux/PostgresSwitch operation keys, chosen
	// to disambiguate the TWO distinct registered documents that both
	// invoke the SAME GraphQL root field (`analytics`) -- unlike every
	// other row in this map, where the key already matches the GraphQL
	// field name 1:1. operationForDocument resolves by DOCUMENT DIGEST,
	// never by GraphQL operation/field name, so this key only has to be
	// internally consistent across this map and digestByOperation's reverse
	// index -- it is never compared against request text.
	// "investmentBreakdownTeam"/"investmentBreakdownRepository" (CHAOS-12698)
	// are two more keys over `analytics`: the investmentBreakdown body under
	// acr's own operation names, one registry row per acr policy entry.
	//
	// This is cmd/registrydump's parse target -- see
	// mountedRouteLogMessage's doc comment above for why this literal's
	// exact shape (a single `digestByOperation := map[string]string{...}`
	// assignment) must stay untouched.
	digestByOperation := map[string]string{
		"featureFlags":                      digestHex(registeredFeatureFlagsDocument),
		"reviewEdges":                       digestHex(registeredReviewEdgesDocument),
		"cognitiveLoad":                     digestHex(registeredCognitiveLoadDocument),
		"complexityTimeseries":              digestHex(registeredComplexityTimeseriesDocument),
		"hotspots":                          digestHex(registeredHotspotsDocument),
		"operatingReview":                   digestHex(registeredOperatingReviewDocument),
		"home":                              digestHex(registeredHomeDocument),
		"releaseImpact":                     digestHex(registeredReleaseImpactDocument),
		"workGraphEdges":                    digestHex(registeredWorkGraphEdgesDocument),
		"workGraphFlow":                     digestHex(registeredWorkGraphFlowDocument),
		"workUnitTeamAttributions":          digestHex(registeredWorkUnitTeamAttributionsDocument),
		"workGraphArtifacts":                digestHex(registeredWorkGraphArtifactsDocument),
		"flowMatrix":                        digestHex(registeredFlowMatrixDocument),
		"investmentBreakdown":               digestHex(registeredInvestmentBreakdownDocument),
		"investmentBreakdownTeam":           digestHex(registeredInvestmentBreakdownTeamDocument),
		"investmentBreakdownRepository":     digestHex(registeredInvestmentBreakdownRepositoryDocument),
		"teamWorkItemBreakdown":             digestHex(registeredTeamWorkItemBreakdownDocument),
		"investmentEvidenceQuality":         digestHex(registeredInvestmentEvidenceQualityDocument),
		"investmentFull":                    digestHex(registeredInvestmentFullDocument),
		"capacityForecast":                  digestHex(registeredCapacityForecastDocument),
		"capacityCompletionDistribution":    digestHex(registeredCapacityCompletionDistributionDocument),
		"capacityForecasts":                 digestHex(registeredCapacityForecastsDocument),
		"throughputForecast":                digestHex(registeredThroughputForecastDocument),
		"featureFlagEvents":                 digestHex(registeredFeatureFlagEventsDocument),
		"pr":                                digestHex(registeredPrDetailDocument),
		"securityOverview":                  digestHex(registeredSecurityOverviewDocument),
		"securityAlerts":                    digestHex(registeredSecurityAlertsDocument),
		"connectorsDataHealth":              digestHex(registeredConnectorsDataHealthDocument),
		"dataHealthIdentity":                digestHex(registeredDataHealthIdentityDocument),
		"metricLineage":                     digestHex(registeredMetricLineageDocument),
		"mappingCoverageHealth":             digestHex(registeredMappingCoverageHealthDocument),
		"catalogValues":                     digestHex(registeredCatalogValuesDocument),
		"acrRepositoryScopes":               digestHex(registeredAcrRepositoryScopesDocument),
		"busFactor":                         digestHex(registeredBusFactorDocument),
		"testOpsPipeline":                   digestHex(registeredTestOpsPipelineDocument),
		"testOpsCoverage":                   digestHex(registeredTestOpsCoverageDocument),
		"featureFlagTimeseries":             digestHex(registeredFeatureFlagTimeseriesDocument),
		"savedReports":                      digestHex(registeredSavedReportsDocument),
		"savedReport":                       digestHex(registeredSavedReportDocument),
		"reportRuns":                        digestHex(registeredReportRunsDocument),
		"createSavedReport":                 digestHex(registeredCreateSavedReportDocument),
		"updateSavedReport":                 digestHex(registeredUpdateSavedReportDocument),
		"deleteSavedReport":                 digestHex(registeredDeleteSavedReportDocument),
		"cloneSavedReport":                  digestHex(registeredCloneSavedReportDocument),
		"triggerReport":                     digestHex(registeredTriggerReportDocument),
		"productTelemetryDashboard":         digestHex(registeredProductTelemetryDashboardDocument),
		"productTelemetryPlatformDashboard": digestHex(registeredProductTelemetryPlatformDashboardDocument),
		"experiments":                       digestHex(registeredExperimentsDocument),
		"aiImpactSummary":                   digestHex(registeredAiImpactSummaryDocument),
		"aiComparison":                      digestHex(registeredAiComparisonDocument),
		"aiReviewLoad":                      digestHex(registeredAiReviewLoadDocument),
		"compoundingRisk":                   digestHex(registeredCompoundingRiskDocument),
		"aiOpportunities":                   digestHex(registeredAiOpportunitiesDocument),
		"improveOpportunities":              digestHex(registeredImproveOpportunitiesDocument),
		"aiGovernanceSummary":               digestHex(registeredAiGovernanceSummaryDocument),
		"aiWorkflowDrilldown":               digestHex(registeredAiWorkflowDrilldownDocument),
		"aiRiskBreakdown":                   digestHex(registeredAiRiskBreakdownDocument),
		"aiAttributedPrs":                   digestHex(registeredAiAttributedPrsDocument),
		"aiAttributionOverview":             digestHex(registeredAiAttributionOverviewDocument),
		"testopsRisk":                       digestHex(registeredTestopsRiskDocument),
		"testopsJobFailures":                digestHex(registeredTestopsJobFailuresDocument),
		"testopsTestWindow":                 digestHex(registeredTestopsTestWindowDocument),
		"coverageBaselines":                 digestHex(registeredCoverageBaselinesDocument),
		"coverageScopeBaseline":             digestHex(registeredCoverageScopeBaselineDocument),
		"sourceHealth":                      digestHex(registeredSourceHealthDocument),
		"workItemTeamAttributions":          digestHex(registeredWorkItemTeamAttributionsDocument),
		"recommendations":                   digestHex(registeredRecommendationsDocument),
	}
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

// legacyDigestsByOperation lists, per operation, the digests of the registered texts it accepted BEFORE its
// current one (CHAOS-8000 dual accept). A request carrying a legacy text resolves to the same operation as one
// carrying the current text, so a web build still on the old text keeps working while the new text rolls out;
// the operation keeps ONE current document in digestByOperation. Each legacy text is a
// `registered<Operation>V<n>Document` const (a literal, so cmd/registrydump can read it) named once here and never in
// digestByOperation. The literal below is cmd/registrydump's second parse target: keep its exact shape
// (`"<operation>": {digestHex(<constIdent>), ...}`). Empty = every operation accepts one text.
var legacyDigestsByOperation = map[string][]string{
	"testOpsPipeline":       {digestHex(registeredTestOpsPipelineV1Document), digestHex(registeredTestOpsPipelineV2Document), digestHex(registeredTestOpsPipelineV3Document)},
	"testOpsCoverage":       {digestHex(registeredTestOpsCoverageV1Document), digestHex(registeredTestOpsCoverageV2Document)},
	"testopsJobFailures":    {digestHex(registeredTestopsJobFailuresV1Document)},
	"testopsTestWindow":     {digestHex(registeredTestopsTestWindowV1Document), digestHex(registeredTestopsTestWindowV2Document)},
	"testopsRisk":           {digestHex(registeredTestopsRiskV1Document), digestHex(registeredTestopsRiskV2Document), digestHex(registeredTestopsRiskV3Document), digestHex(registeredTestopsRiskV4Document), digestHex(registeredTestopsRiskV5Document)},
	"dataHealthIdentity":    {digestHex(registeredDataHealthIdentityV1Document), digestHex(registeredDataHealthIdentityV2Document)},
	"connectorsDataHealth":  {digestHex(registeredConnectorsDataHealthV1Document)},
	"metricLineage":         {digestHex(registeredMetricLineageV1Document)},
	"mappingCoverageHealth": {digestHex(registeredMappingCoverageHealthV1Document)},
	"aiGovernanceSummary":   {digestHex(registeredAiGovernanceSummaryV1Document)},
	"aiAttributionOverview": {digestHex(registeredAiAttributionOverviewV1Document)},
	"aiReviewLoad":          {digestHex(registeredAiReviewLoadV1Document)},
	"aiOpportunities":       {digestHex(registeredAiOpportunitiesV1Document)},
	"aiWorkflowDrilldown":   {digestHex(registeredAiWorkflowDrilldownV1Document)},
	"capacityForecast":      {digestHex(registeredCapacityForecastV2Document), digestHex(registeredCapacityForecastV3Document)},
	"capacityForecasts":     {digestHex(registeredCapacityForecastsV1Document)},
	"cognitiveLoad":         {digestHex(registeredCognitiveLoadV1Document)},
	"compoundingRisk":       {digestHex(registeredCompoundingRiskV1Document), digestHex(registeredCompoundingRiskV2Document)},
	"coverageScopeBaseline": {digestHex(registeredCoverageScopeBaselineV1Document)},
	"hotspots":              {digestHex(registeredHotspotsV1Document)},
	"home":                  {digestHex(registeredHomeV1Document), digestHex(registeredHomeV2Document), digestHex(registeredHomeV3Document), digestHex(registeredHomeV4Document), digestHex(registeredHomeV5Document), digestHex(registeredHomeV6Document), digestHex(registeredHomeV7Document), digestHex(registeredHomeV8Document), digestHex(registeredHomeV9Document), digestHex(registeredHomeV10Document), digestHex(registeredHomeV11Document), digestHex(registeredHomeV12Document), digestHex(registeredHomeV13Document)},
	"improveOpportunities":  {digestHex(registeredImproveOpportunitiesV1Document), digestHex(registeredImproveOpportunitiesV2Document)},
	"operatingReview":       {digestHex(registeredOperatingReviewV1Document), digestHex(registeredOperatingReviewV2Document), digestHex(registeredOperatingReviewV3Document), digestHex(registeredOperatingReviewV4Document), digestHex(registeredOperatingReviewV5Document), digestHex(registeredOperatingReviewV6Document)},
	"reviewEdges":           {digestHex(registeredReviewEdgesV1Document)},
	"investmentFull":        {digestHex(registeredInvestmentFullV1Document)},
	"investmentBreakdown":   {digestHex(registeredInvestmentBreakdownV1Document)},
	"throughputForecast":    {digestHex(registeredThroughputForecastV1Document), digestHex(registeredThroughputForecastV2Document), digestHex(registeredThroughputForecastV3Document), digestHex(registeredThroughputForecastV4Document)},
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
