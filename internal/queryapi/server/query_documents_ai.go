package server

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

var aiDocumentRegistrations = []documentRegistration{
	{Operation: "aiImpactSummary", Current: registeredAiImpactSummaryDocument},
	{Operation: "aiComparison", Current: registeredAiComparisonDocument},
	{Operation: "aiReviewLoad", Current: registeredAiReviewLoadDocument, Legacy: []string{registeredAiReviewLoadV1Document}},
	{Operation: "aiOpportunities", Current: registeredAiOpportunitiesDocument, Legacy: []string{registeredAiOpportunitiesV1Document}},
	{Operation: "improveOpportunities", Current: registeredImproveOpportunitiesDocument, Legacy: []string{registeredImproveOpportunitiesV1Document, registeredImproveOpportunitiesV2Document}},
	{Operation: "aiGovernanceSummary", Current: registeredAiGovernanceSummaryDocument, Legacy: []string{registeredAiGovernanceSummaryV1Document}},
	{Operation: "aiWorkflowDrilldown", Current: registeredAiWorkflowDrilldownDocument, Legacy: []string{registeredAiWorkflowDrilldownV1Document}},
	{Operation: "aiRiskBreakdown", Current: registeredAiRiskBreakdownDocument},
	{Operation: "aiAttributedPrs", Current: registeredAiAttributedPrsDocument},
	{Operation: "aiAttributionOverview", Current: registeredAiAttributionOverviewDocument, Legacy: []string{registeredAiAttributionOverviewV1Document}},
	{Operation: "experiments", Current: registeredExperimentsDocument},
	{Operation: "recommendations", Current: registeredRecommendationsDocument},
}
