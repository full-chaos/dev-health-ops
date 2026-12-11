package server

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

// "investmentBreakdown" and "investmentFull" (CHAOS-4538) are this route's own operation keys for two documents that
// both select the GraphQL root field analytics; "investmentBreakdownTeam" and "investmentBreakdownRepository"
// (CHAOS-12698) are two more, the investmentBreakdown body under acr's operation names. operationForDocument
// resolves by document digest, never by GraphQL operation or field name.
var investmentDocumentRegistrations = []documentRegistration{
	{Operation: "flowMatrix", Current: registeredFlowMatrixDocument},
	{Operation: "investmentBreakdown", Current: registeredInvestmentBreakdownDocument, Legacy: []string{registeredInvestmentBreakdownV1Document}},
	{Operation: "investmentBreakdownTeam", Current: registeredInvestmentBreakdownTeamDocument},
	{Operation: "investmentBreakdownRepository", Current: registeredInvestmentBreakdownRepositoryDocument},
	{Operation: "teamWorkItemBreakdown", Current: registeredTeamWorkItemBreakdownDocument},
	{Operation: "investmentEvidenceQuality", Current: registeredInvestmentEvidenceQualityDocument},
	{Operation: "investmentFull", Current: registeredInvestmentFullDocument, Legacy: []string{registeredInvestmentFullV1Document}},
}
