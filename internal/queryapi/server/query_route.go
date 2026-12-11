// CHAOS-8702: the per-row switch these comments call PostgresSwitch is gone. Every registered document is served
// (routeswitch.NewCatalogSwitch) and no routing row decides it; where a comment below describes registration as not
// enabling a document, it describes the history before that change.
//
// CHAOS-4367 Wave 1: wires the ONE live route this binary now serves --
// featureFlags -- behind routeswitch.Mux, gated by the internal identity carrier. See
// main.go's package doc for what Wave 0 left empty; this file is what
// Wave 1 adds on top of it.
//
// CHAOS-4368 Wave 2 adds a SECOND operation, reviewEdges, on the same
// /query route and the same routeswitch.Mux + PostgresSwitch pipeline --
// each operation gets its own registered document + digest + Mux
// registration. query-api serves every registered operation (routeswitch.NewCatalogSwitch): no routing row
// decides it.
package server

import (
	"fmt"
	"log"
	"maps"
	"net/http"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/featureflags"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/routeswitch"
)

// digestHex is a thin wrapper over the ONE canonical document-digest
// algorithm (CHAOS-4696): sha256(strings.TrimSpace(text)), hex-encoded,
// now shared code in internal/queryapi/digest so
// cmd/registrydump computes the EXACT SAME digest this
// running process does -- not a second hand-typed copy of a two-line
// function that could silently drift from this one. (The schema-digest
// half -- digest.Schema(schemav1.SDL), computed in buildQueryRoute for
// routeswitch.PostgresSwitch's own routing key -- is a separate concern;
// this function is document digest only.)
func digestHex(document string) string {
	return digest.Document(document)
}

// newQueryHandlerWithEdge builds the /query, proof, proof-write and registry handlers over the edge carrier the caller
// built (buildQueryEdgeAuthenticatorFromEnv), so /buildinfo shares the same one.
func newQueryHandlerWithEdge(chClient featureflags.QueryClient, pgPool *pgxpool.Pool, schemaDigest string, getenv getenvFunc, edgeAuth *policy.Authenticator, edgeStore policy.Store, classSwitches ...routeswitch.Switch) (http.HandlerFunc, http.HandlerFunc, http.HandlerFunc, http.HandlerFunc, error) {
	// digestByOperation is this route's registered-document inventory: operation -> the digest of its current
	// registered text, built once from the registration tables (query_documents.go). Each call gets its own copy.
	if documentRegistryErr != nil {
		return nil, nil, nil, nil, fmt.Errorf("query-api: registered documents: %w", documentRegistryErr)
	}
	digestByOperation := maps.Clone(registeredDigestByOperation)
	// CHAOS-4710 deliverable 3: log the mounted set HERE, where
	// digestByOperation actually lives, rather than handing main.go a
	// hand-typed guess of what this function registers -- see
	// mountedRouteLogMessage's doc comment for why this is not a
	// package-level function main.go can call directly.
	log.Print(mountedRouteLogMessage(digestByOperation))
	// Both are built from THIS map and THIS schemaDigest -- the same two
	// values PostgresSwitch is about to be constructed with -- so neither
	// can describe a registration set this route does not actually have.
	// That is the same by-construction discipline mountedRouteLogMessage
	// above exists to enforce, applied to the two surfaces an operator
	// uses to answer "is anything actually enabled?".
	registryHandler := newRegistryHandler(schemaDigest, digestByOperation)
	// CHAOS-8702: the serving switch reads no routing row -- a registered operation is served
	// (routeswitch/catalog_switch.go). The proof switch below and the class-row switch
	// (newClassRowSwitch) still read rows: a measurement route needs a row and an MCP class root with no
	// row is dark.
	sw := routeswitch.NewCatalogSwitch(digestByOperation)
	routeMux := routeswitch.NewMux(sw)

	// operationByDigest is digestByOperation's reverse index, built once
	// here rather than on every request -- operationForDocument does a
	// single map lookup per request, not a linear scan.
	operationByDigest, err := buildOperationByDigest(digestByOperation, legacyDigestsByOperation)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("query-api: %w", err)
	}

	gqlHandler := newGraphQLServer(&graph.Resolver{ClickHouse: chClient, Postgres: pgPool, ReportWriter: newReportWriter(pgPool, jobContractRoot)})
	for operation := range digestByOperation {
		routeMux.Register(operation, gqlHandler)
	}

	// CHAOS-5425: the SAME pipeline is built a second time for the measurement-only proof route, so a
	// proof exercises the real path. Both handlers share newDocumentDispatchHandler below -- byte-identical
	// ingress, body-size contract, document resolution, bearer/envelope verification and org context. The
	// catalog switch serves every registered operation, as on the serving route: no routing row decides it.
	proofMux := routeswitch.NewMux(routeswitch.NewCatalogSwitch(digestByOperation))
	for operation := range digestByOperation {
		proofMux.Register(operation, gqlHandler)
	}

	// CHAOS-7096: a THIRD instance of the same shared pipeline, over its own
	// Switch, independent of any routing state -- a proof-write operation
	// is by definition one CHAOS-6098 could not yet get a receipt for at its
	// target mode, so gating it on that mode would recreate the exact
	// circularity this route exists to break (routing_enable.go's
	// ErrEnableUnproven). "Off by default" instead lives in the two gates
	// OUTSIDE this Switch: mountProofWriteRoute's posture check (server.go,
	// mirrors mountProofRoute) decides whether this handler is mounted on
	// any listener at all, and orgAllowed decides per-request whether THIS
	// caller may use it (go_api_proof_orgs, empty on every deployment until
	// an operator runs `dho goapi routing proof-org add`). A request
	// reaching proofWriteMux.Dispatch has already passed both.
	proofWriteOperations := make(routeswitch.StaticSwitch, len(digestByOperation))
	for operation := range digestByOperation {
		proofWriteOperations[operation] = true
	}
	proofWriteMux := routeswitch.NewMux(proofWriteOperations)
	for operation := range digestByOperation {
		proofWriteMux.Register(operation, gqlHandler)
	}
	orgAllowed := newProofOrgAllowed(pgPool)

	// CHAOS-7831: the class-row switch is the one the MCP listener uses (same type, same keys, live read); only the serving handler is gated: the
	// proof handlers measure a root BEFORE it is enabled and must keep running on a dark one.
	// buildQueryRoute passes the ONE switch instance it also gives the MCP handler; a caller that passes none (the unit tests) gets one built the same way.
	classSwitch := newClassRowSwitch(pgPool)
	if len(classSwitches) > 0 {
		classSwitch = classSwitches[0]
	}
	classGate := newClassRowGate(classSwitch)
	return newDocumentDispatchHandler(getenv, routeMux, operationByDigest, edgeAuth, edgeStore, "", nil, classGate),
		newDocumentDispatchHandler(getenv, proofMux, operationByDigest, edgeAuth, edgeStore, digest.KindQuery, nil),
		newDocumentDispatchHandler(getenv, proofWriteMux, operationByDigest, edgeAuth, edgeStore, digest.KindMutation, orgAllowed),
		registryHandler, nil
}

// The registration tables: one row per served operation, read by buildDocumentRegistry and by cmd/registrydump.
// Each Legacy list keeps the order of the texts it accepted before (CHAOS-8000 dual accept). A row is keyed and on
// one line; a table is never written after its declaration.

var featureFlagDocumentRegistrations = []documentRegistration{
	{Operation: "featureFlags", Current: registeredFeatureFlagsDocument},
	{Operation: "featureFlagEvents", Current: registeredFeatureFlagEventsDocument},
	{Operation: "featureFlagTimeseries", Current: registeredFeatureFlagTimeseriesDocument},
}

var codeHealthDocumentRegistrations = []documentRegistration{
	{Operation: "reviewEdges", Current: registeredReviewEdgesDocument, Legacy: []string{registeredReviewEdgesV1Document}},
	{Operation: "cognitiveLoad", Current: registeredCognitiveLoadDocument, Legacy: []string{registeredCognitiveLoadV1Document}},
	{Operation: "complexityTimeseries", Current: registeredComplexityTimeseriesDocument},
	{Operation: "hotspots", Current: registeredHotspotsDocument, Legacy: []string{registeredHotspotsV1Document}},
	{Operation: "busFactor", Current: registeredBusFactorDocument},
	{Operation: "compoundingRisk", Current: registeredCompoundingRiskDocument, Legacy: []string{registeredCompoundingRiskV1Document, registeredCompoundingRiskV2Document}},
}

var operatingReviewDocumentRegistrations = []documentRegistration{
	{Operation: "operatingReview", Current: registeredOperatingReviewDocument, Legacy: []string{registeredOperatingReviewV1Document, registeredOperatingReviewV2Document, registeredOperatingReviewV3Document, registeredOperatingReviewV4Document, registeredOperatingReviewV5Document, registeredOperatingReviewV6Document}},
}

var homeDocumentRegistrations = []documentRegistration{
	{Operation: "home", Current: registeredHomeDocument, Legacy: []string{registeredHomeV1Document, registeredHomeV2Document, registeredHomeV3Document, registeredHomeV4Document, registeredHomeV5Document, registeredHomeV6Document, registeredHomeV7Document, registeredHomeV8Document, registeredHomeV9Document, registeredHomeV10Document, registeredHomeV11Document, registeredHomeV12Document, registeredHomeV13Document}},
}

var workGraphDocumentRegistrations = []documentRegistration{
	{Operation: "workGraphEdges", Current: registeredWorkGraphEdgesDocument},
	{Operation: "releaseImpact", Current: registeredReleaseImpactDocument},
	{Operation: "workUnitTeamAttributions", Current: registeredWorkUnitTeamAttributionsDocument},
	{Operation: "workGraphFlow", Current: registeredWorkGraphFlowDocument},
	{Operation: "workGraphArtifacts", Current: registeredWorkGraphArtifactsDocument},
	{Operation: "workItemTeamAttributions", Current: registeredWorkItemTeamAttributionsDocument},
	{Operation: "pr", Current: registeredPrDetailDocument},
}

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

var forecastDocumentRegistrations = []documentRegistration{
	{Operation: "capacityForecast", Current: registeredCapacityForecastDocument, Legacy: []string{registeredCapacityForecastV2Document, registeredCapacityForecastV3Document}},
	{Operation: "capacityCompletionDistribution", Current: registeredCapacityCompletionDistributionDocument},
	{Operation: "capacityForecasts", Current: registeredCapacityForecastsDocument, Legacy: []string{registeredCapacityForecastsV1Document}},
	{Operation: "throughputForecast", Current: registeredThroughputForecastDocument, Legacy: []string{registeredThroughputForecastV1Document, registeredThroughputForecastV2Document, registeredThroughputForecastV3Document, registeredThroughputForecastV4Document}},
}

var testOpsDocumentRegistrations = []documentRegistration{
	{Operation: "testOpsPipeline", Current: registeredTestOpsPipelineDocument, Legacy: []string{registeredTestOpsPipelineV1Document, registeredTestOpsPipelineV2Document, registeredTestOpsPipelineV3Document}},
	{Operation: "testOpsCoverage", Current: registeredTestOpsCoverageDocument, Legacy: []string{registeredTestOpsCoverageV1Document, registeredTestOpsCoverageV2Document}},
	{Operation: "testopsJobFailures", Current: registeredTestopsJobFailuresDocument, Legacy: []string{registeredTestopsJobFailuresV1Document}},
	{Operation: "testopsTestWindow", Current: registeredTestopsTestWindowDocument, Legacy: []string{registeredTestopsTestWindowV1Document, registeredTestopsTestWindowV2Document}},
	{Operation: "testopsRisk", Current: registeredTestopsRiskDocument, Legacy: []string{registeredTestopsRiskV1Document, registeredTestopsRiskV2Document, registeredTestopsRiskV3Document, registeredTestopsRiskV4Document, registeredTestopsRiskV5Document}},
	{Operation: "coverageBaselines", Current: registeredCoverageBaselinesDocument},
	{Operation: "coverageScopeBaseline", Current: registeredCoverageScopeBaselineDocument, Legacy: []string{registeredCoverageScopeBaselineV1Document}},
}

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

var securityDocumentRegistrations = []documentRegistration{
	{Operation: "securityOverview", Current: registeredSecurityOverviewDocument},
	{Operation: "securityAlerts", Current: registeredSecurityAlertsDocument},
}

var dataHealthDocumentRegistrations = []documentRegistration{
	{Operation: "sourceHealth", Current: registeredSourceHealthDocument},
	{Operation: "catalogValues", Current: registeredCatalogValuesDocument},
	{Operation: "acrRepositoryScopes", Current: registeredAcrRepositoryScopesDocument},
	{Operation: "connectorsDataHealth", Current: registeredConnectorsDataHealthDocument, Legacy: []string{registeredConnectorsDataHealthV1Document}},
	{Operation: "dataHealthIdentity", Current: registeredDataHealthIdentityDocument, Legacy: []string{registeredDataHealthIdentityV1Document, registeredDataHealthIdentityV2Document}},
	{Operation: "metricLineage", Current: registeredMetricLineageDocument, Legacy: []string{registeredMetricLineageV1Document}},
	{Operation: "mappingCoverageHealth", Current: registeredMappingCoverageHealthDocument, Legacy: []string{registeredMappingCoverageHealthV1Document}},
}

var productTelemetryDocumentRegistrations = []documentRegistration{
	{Operation: "productTelemetryDashboard", Current: registeredProductTelemetryDashboardDocument},
	{Operation: "productTelemetryPlatformDashboard", Current: registeredProductTelemetryPlatformDashboardDocument},
}

// buildOperationByDigest is the reverse index digest -> operation over every accepted text: each operation's
// current digest plus its legacy ones. A digest that maps to two operations is refused (the lookup would be
// ambiguous), and so is a legacy entry for an operation digestByOperation does not register.
func buildOperationByDigest(digestByOperation map[string]string, legacy map[string][]string) (map[string]string, error) {
	out := make(map[string]string, len(digestByOperation))
	for operation, digest := range digestByOperation {
		if other, dup := out[digest]; dup {
			return nil, fmt.Errorf("digest %s is registered for both %q and %q", digest, other, operation)
		}
		out[digest] = operation
	}
	operations := make([]string, 0, len(legacy))
	for operation := range legacy {
		operations = append(operations, operation)
	}
	sort.Strings(operations)
	for _, operation := range operations {
		if _, registered := digestByOperation[operation]; !registered {
			return nil, fmt.Errorf("legacy digests for %q, which is not a registered operation", operation)
		}
		for _, digest := range legacy[operation] {
			if other, dup := out[digest]; dup {
				return nil, fmt.Errorf("legacy digest %s of %q is already registered for %q", digest, operation, other)
			}
			out[digest] = operation
		}
	}
	return out, nil
}
