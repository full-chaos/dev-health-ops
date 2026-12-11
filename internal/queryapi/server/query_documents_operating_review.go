package server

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

var operatingReviewDocumentRegistrations = []documentRegistration{
	{Operation: "operatingReview", Current: registeredOperatingReviewDocument, Legacy: []string{registeredOperatingReviewV1Document, registeredOperatingReviewV2Document, registeredOperatingReviewV3Document, registeredOperatingReviewV4Document, registeredOperatingReviewV5Document, registeredOperatingReviewV6Document}},
}
