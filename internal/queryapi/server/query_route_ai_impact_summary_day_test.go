package server

import (
	"os"
	"strings"
	"testing"
)

// CHAOS-7992: the web Impact page asks aiImpactSummary for `daily.day` (the field the Go API added with
// CHAOS-7774). query-api matches a request to its operation by the digest of the EXACT text, so the registered
// document and the captured wire fixture must carry that selection, and the wire-parity pair (the web branch
// of the same name) must agree.
func TestRegisteredAiImpactSummaryDocument_RequestsDayInDaily(t *testing.T) {
	raw, err := os.ReadFile("testdata/wire_capture/aiimpactsummary_captured.graphql")
	if err != nil {
		t.Fatal(err)
	}
	for name, doc := range map[string]string{
		"registered const":      registeredAiImpactSummaryDocument,
		"captured wire fixture": string(raw),
	} {
		start := strings.Index(doc, "daily {")
		if start < 0 {
			t.Fatalf("%s: no daily selection", name)
		}
		daily := doc[start:]
		daily = daily[:strings.Index(daily, "}")]
		if !strings.Contains(daily, "\n      day\n") {
			t.Errorf("%s: the daily selection does not request day:\n%s", name, daily)
		}
	}
}

// CHAOS-8001: the old text (no daily.day) is no longer registered; legacy_removed_test.go holds its refusal.
func TestAiImpactSummary_KeepsOneRegisteredText(t *testing.T) {
	byDigest, err := buildOperationByDigest(
		map[string]string{"aiImpactSummary": digestHex(registeredAiImpactSummaryDocument)},
		map[string][]string{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if op, ok := operationForDocument(registeredAiImpactSummaryDocument, byDigest); !ok || op != "aiImpactSummary" {
		t.Errorf("current text resolves to %q, %v; want aiImpactSummary, true", op, ok)
	}
	s := registeredAiImpactSummaryDocument[strings.Index(registeredAiImpactSummaryDocument, "daily {"):]
	if !strings.Contains(s[:strings.Index(s, "}")], "\n      day\n") {
		t.Error("the current text does not request day")
	}
}
