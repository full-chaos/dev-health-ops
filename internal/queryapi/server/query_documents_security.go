package server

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

var securityDocumentRegistrations = []documentRegistration{
	{Operation: "securityOverview", Current: registeredSecurityOverviewDocument},
	{Operation: "securityAlerts", Current: registeredSecurityAlertsDocument},
}
