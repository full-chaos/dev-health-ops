package server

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

var testOpsDocumentRegistrations = []documentRegistration{
	{Operation: "testOpsPipeline", Current: registeredTestOpsPipelineDocument, Legacy: []string{registeredTestOpsPipelineV1Document, registeredTestOpsPipelineV2Document, registeredTestOpsPipelineV3Document}},
	{Operation: "testOpsCoverage", Current: registeredTestOpsCoverageDocument, Legacy: []string{registeredTestOpsCoverageV1Document, registeredTestOpsCoverageV2Document}},
	{Operation: "testopsJobFailures", Current: registeredTestopsJobFailuresDocument, Legacy: []string{registeredTestopsJobFailuresV1Document}},
	{Operation: "testopsTestWindow", Current: registeredTestopsTestWindowDocument, Legacy: []string{registeredTestopsTestWindowV1Document, registeredTestopsTestWindowV2Document}},
	{Operation: "testopsRisk", Current: registeredTestopsRiskDocument, Legacy: []string{registeredTestopsRiskV1Document, registeredTestopsRiskV2Document, registeredTestopsRiskV3Document, registeredTestopsRiskV4Document, registeredTestopsRiskV5Document}},
	{Operation: "coverageBaselines", Current: registeredCoverageBaselinesDocument},
	{Operation: "coverageScopeBaseline", Current: registeredCoverageScopeBaselineDocument, Legacy: []string{registeredCoverageScopeBaselineV1Document}},
}
