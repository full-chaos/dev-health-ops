package server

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

var dataHealthDocumentRegistrations = []documentRegistration{
	{Operation: "sourceHealth", Current: registeredSourceHealthDocument},
	{Operation: "catalogValues", Current: registeredCatalogValuesDocument},
	{Operation: "acrRepositoryScopes", Current: registeredAcrRepositoryScopesDocument},
	{Operation: "connectorsDataHealth", Current: registeredConnectorsDataHealthDocument, Legacy: []string{registeredConnectorsDataHealthV1Document}},
	{Operation: "dataHealthIdentity", Current: registeredDataHealthIdentityDocument, Legacy: []string{registeredDataHealthIdentityV1Document, registeredDataHealthIdentityV2Document}},
	{Operation: "metricLineage", Current: registeredMetricLineageDocument, Legacy: []string{registeredMetricLineageV1Document}},
	{Operation: "mappingCoverageHealth", Current: registeredMappingCoverageHealthDocument, Legacy: []string{registeredMappingCoverageHealthV1Document}},
}
