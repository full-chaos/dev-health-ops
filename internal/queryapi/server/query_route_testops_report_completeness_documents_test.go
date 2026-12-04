package server

import (
	"strings"
	"testing"
)

// reportCompletenessBucketSelection is what the web Tests tab adds to every timeseries bucket of `testOpsPipeline`
// (CHAOS-14845): the report completeness of the bucket, so the trend chart marks a day whose runs are not known to be
// complete. The cache exchange adds __typename to the object.
const reportCompletenessBucketSelection = `        reportCompleteness {
          reportRuns
          partialRuns
          unmarkedRuns
          unmeasuredDays
          __typename
        }
`

// testOpsPipelineFilterEmptyReasonWireText is the text the web sends before it selects reportCompleteness (the
// CHAOS-13868 text); testOpsPipelineReportCompletenessWireText is the same text with the bucket selection after
// `value`, the exact text the new web build sends.
const testOpsPipelineFilterEmptyReasonWireText = `query TestOpsPipeline($orgId: String!, $batch: AnalyticsRequestInput!) {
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

var testOpsPipelineReportCompletenessWireText = strings.Replace(testOpsPipelineFilterEmptyReasonWireText,
	"        value\n        __typename\n      }\n      __typename\n    }\n    breakdowns",
	"        value\n"+reportCompletenessBucketSelection+"        __typename\n      }\n      __typename\n    }\n    breakdowns", 1)

// CHAOS-14845: query-api matches a request to its operation by the digest of the EXACT text, so the text that selects
// reportCompleteness must be registered before any web build sends it, and every text a web build sent before keeps
// routing to `testOpsPipeline` (a legacy digest). An unregistered text is a 404 before GraphQL runs.
func TestTestOpsPipelineReportCompletenessDocument_IsRegisteredAndTheOldTextsStayAccepted(t *testing.T) {
	if !strings.Contains(testOpsPipelineReportCompletenessWireText, "reportCompleteness {") {
		t.Fatal("the new wire text was not built: the base text moved")
	}
	byDigest, err := buildOperationByDigest(
		map[string]string{"testOpsPipeline": digestHex(registeredTestOpsPipelineDocument)},
		map[string][]string{"testOpsPipeline": legacyDigestsByOperation["testOpsPipeline"]},
	)
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"the text that selects reportCompleteness": testOpsPipelineReportCompletenessWireText,
		"the text before it (filterEmptyReason)":   testOpsPipelineFilterEmptyReasonWireText,
	} {
		if op, ok := operationForDocument(text, byDigest); !ok || op != "testOpsPipeline" {
			t.Errorf("%s resolves to %q, %v; want testOpsPipeline, true", name, op, ok)
		}
	}
	if registeredTestOpsPipelineDocument != testOpsPipelineReportCompletenessWireText {
		t.Errorf("the current testOpsPipeline text is not the text that selects reportCompleteness")
	}
}
