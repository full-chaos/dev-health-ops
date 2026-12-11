package server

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

var workGraphDocumentRegistrations = []documentRegistration{
	{Operation: "workGraphEdges", Current: registeredWorkGraphEdgesDocument},
	{Operation: "releaseImpact", Current: registeredReleaseImpactDocument},
	{Operation: "workUnitTeamAttributions", Current: registeredWorkUnitTeamAttributionsDocument},
	{Operation: "workGraphFlow", Current: registeredWorkGraphFlowDocument},
	{Operation: "workGraphArtifacts", Current: registeredWorkGraphArtifactsDocument},
	{Operation: "workItemTeamAttributions", Current: registeredWorkItemTeamAttributionsDocument},
	{Operation: "pr", Current: registeredPrDetailDocument},
}
