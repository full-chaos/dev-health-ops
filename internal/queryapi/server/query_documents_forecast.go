package server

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

var forecastDocumentRegistrations = []documentRegistration{
	{Operation: "capacityForecast", Current: registeredCapacityForecastDocument, Legacy: []string{registeredCapacityForecastV2Document, registeredCapacityForecastV3Document}},
	{Operation: "capacityCompletionDistribution", Current: registeredCapacityCompletionDistributionDocument},
	{Operation: "capacityForecasts", Current: registeredCapacityForecastsDocument, Legacy: []string{registeredCapacityForecastsV1Document}},
	{Operation: "throughputForecast", Current: registeredThroughputForecastDocument, Legacy: []string{registeredThroughputForecastV1Document, registeredThroughputForecastV2Document, registeredThroughputForecastV3Document, registeredThroughputForecastV4Document}},
}
