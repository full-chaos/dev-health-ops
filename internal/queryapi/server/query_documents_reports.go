package server

// registeredSavedReportsDocument is the registered document for the `savedReports`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/saved_reports_captured.graphql).
const registeredSavedReportsDocument = `query savedReports($orgId: String!, $limit: Int, $offset: Int) {
  savedReports(orgId: $orgId, limit: $limit, offset: $offset) {
    items {
      id
      orgId
      name
      description
      reportPlan
      isTemplate
      isActive
      lastRunAt
      lastRunStatus
      createdAt
      updatedAt
      __typename
    }
    total
    __typename
  }
}`

// registeredSavedReportDocument is the registered document for the `savedReport`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/saved_report_captured.graphql).
const registeredSavedReportDocument = `query savedReport($orgId: String!, $reportId: String!) {
  savedReport(orgId: $orgId, reportId: $reportId) {
    id
    orgId
    name
    description
    reportPlan
    isTemplate
    templateSourceId
    parameters
    scheduleId
    isActive
    lastRunAt
    lastRunStatus
    createdAt
    updatedAt
    createdBy
    __typename
  }
}`

// registeredReportRunsDocument is the registered document for the `reportRuns`
// operation, the exact wire-form text a real web client sends
// (testdata/wire_capture/report_runs_captured.graphql).
const registeredReportRunsDocument = `query reportRuns($orgId: String!, $reportId: String!, $limit: Int) {
  reportRuns(orgId: $orgId, reportId: $reportId, limit: $limit) {
    items {
      id
      reportId
      status
      startedAt
      completedAt
      durationSeconds
      renderedMarkdown
      artifactUrl
      provenanceRecords
      error
      triggeredBy
      createdAt
      __typename
    }
    total
    __typename
  }
}`

// The saved-report mutation documents, the exact wire-form text a real web
// client sends (testdata/wire_capture/*_saved_report_captured.graphql and
// trigger_report_captured.graphql), produced by the pinned @urql/core the way the
// web repo's graphql-wire-parity check reproduces it.
const registeredCreateSavedReportDocument = `mutation createSavedReport($orgId: String!, $input: CreateSavedReportInput!) {
  createSavedReport(orgId: $orgId, input: $input) {
    id
    orgId
    name
    description
    reportPlan
    isTemplate
    isActive
    createdAt
    updatedAt
    __typename
  }
}`

const registeredUpdateSavedReportDocument = `mutation updateSavedReport($orgId: String!, $reportId: String!, $input: UpdateSavedReportInput!) {
  updateSavedReport(orgId: $orgId, reportId: $reportId, input: $input) {
    id
    orgId
    name
    description
    reportPlan
    isTemplate
    parameters
    scheduleId
    isActive
    lastRunAt
    lastRunStatus
    createdAt
    updatedAt
    __typename
  }
}`

const registeredCloneSavedReportDocument = `mutation cloneSavedReport($orgId: String!, $input: CloneSavedReportInput!) {
  cloneSavedReport(orgId: $orgId, input: $input) {
    id
    orgId
    name
    description
    isActive
    createdAt
    updatedAt
    __typename
  }
}`

const registeredDeleteSavedReportDocument = `mutation deleteSavedReport($orgId: String!, $reportId: String!) {
  deleteSavedReport(orgId: $orgId, reportId: $reportId)
}`

const registeredTriggerReportDocument = `mutation triggerReport($orgId: String!, $reportId: String!) {
  triggerReport(orgId: $orgId, reportId: $reportId) {
    id
    reportId
    status
    startedAt
    triggeredBy
    __typename
  }
}`

var reportDocumentRegistrations = []documentRegistration{
	{Operation: "savedReports", Current: registeredSavedReportsDocument},
	{Operation: "savedReport", Current: registeredSavedReportDocument},
	{Operation: "reportRuns", Current: registeredReportRunsDocument},
	{Operation: "createSavedReport", Current: registeredCreateSavedReportDocument},
	{Operation: "updateSavedReport", Current: registeredUpdateSavedReportDocument},
	{Operation: "deleteSavedReport", Current: registeredDeleteSavedReportDocument},
	{Operation: "cloneSavedReport", Current: registeredCloneSavedReportDocument},
	{Operation: "triggerReport", Current: registeredTriggerReportDocument},
}
