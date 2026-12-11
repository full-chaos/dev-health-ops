package server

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

var codeHealthDocumentRegistrations = []documentRegistration{
	{Operation: "reviewEdges", Current: registeredReviewEdgesDocument, Legacy: []string{registeredReviewEdgesV1Document}},
	{Operation: "cognitiveLoad", Current: registeredCognitiveLoadDocument, Legacy: []string{registeredCognitiveLoadV1Document}},
	{Operation: "complexityTimeseries", Current: registeredComplexityTimeseriesDocument},
	{Operation: "hotspots", Current: registeredHotspotsDocument, Legacy: []string{registeredHotspotsV1Document}},
	{Operation: "busFactor", Current: registeredBusFactorDocument},
	{Operation: "compoundingRisk", Current: registeredCompoundingRiskDocument, Legacy: []string{registeredCompoundingRiskV1Document, registeredCompoundingRiskV2Document}},
}
