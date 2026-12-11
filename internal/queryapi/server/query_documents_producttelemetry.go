package server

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

var productTelemetryDocumentRegistrations = []documentRegistration{
	{Operation: "productTelemetryDashboard", Current: registeredProductTelemetryDashboardDocument},
	{Operation: "productTelemetryPlatformDashboard", Current: registeredProductTelemetryPlatformDashboardDocument},
}
