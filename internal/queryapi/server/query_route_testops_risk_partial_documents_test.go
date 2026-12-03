package server

import (
	"os"
	"strings"
	"testing"
)

// CHAOS-14001: testopsRisk V3 selects qualityDragPartial (the current text adds filterEmptyReason, CHAOS-14502). The
// text a web build sent before it (V2) and the older V1 stay registered, so an older web keeps working while the new
// web rolls out.
func TestTestopsRiskPartialDocuments_AllTextsRoute(t *testing.T) {
	byDigest, err := buildOperationByDigest(
		map[string]string{"testopsRisk": digestHex(registeredTestopsRiskDocument)},
		map[string][]string{"testopsRisk": legacyDigestsByOperation["testopsRisk"]},
	)
	if err != nil {
		t.Fatal(err)
	}
	for name, fixture := range map[string]string{
		"current wire text": "testdata/wire_capture/testopsrisk_captured.graphql",
		"V5 wire text":      "testdata/wire_capture/testopsrisk_v5_captured.graphql",
		"V4 wire text":      "testdata/wire_capture/testopsrisk_v4_captured.graphql",
		"V3 wire text":      "testdata/wire_capture/testopsrisk_v3_captured.graphql",
		"V2 wire text":      "testdata/wire_capture/testopsrisk_v2_captured.graphql",
		"V1 wire text":      "testdata/wire_capture/testopsrisk_v1_captured.graphql",
	} {
		raw, err := os.ReadFile(fixture)
		if err != nil {
			t.Fatal(err)
		}
		if op, ok := operationForDocument(string(raw), byDigest); !ok || op != "testopsRisk" {
			t.Errorf("%s resolves to %q, %v; want testopsRisk, true", name, op, ok)
		}
	}
}

// V3 is V2 plus exactly the qualityDragPartial selection.
func TestTestopsRiskPartialDocuments_V3IsV2PlusThePartialSelection(t *testing.T) {
	if strings.Contains(registeredTestopsRiskV2Document, "qualityDragPartial") || strings.Contains(registeredTestopsRiskV1Document, "qualityDragPartial") {
		t.Fatal("an older text selects qualityDragPartial")
	}
	var kept []string
	selected := 0
	for _, line := range strings.Split(registeredTestopsRiskV3Document, "\n") {
		if strings.TrimSpace(line) == "qualityDragPartial" {
			selected++
			continue
		}
		kept = append(kept, line)
	}
	if selected != 1 {
		t.Fatalf("V3 selects qualityDragPartial %d times, want 1", selected)
	}
	if got := strings.Join(kept, "\n"); got != registeredTestopsRiskV2Document {
		t.Errorf("V3 less qualityDragPartial is not V2:\n%s", got)
	}
	if digestHex(registeredTestopsRiskV3Document) == digestHex(registeredTestopsRiskV2Document) {
		t.Error("the V3 and the V2 text have the same digest: nothing would be dual-accepted")
	}
}

// CHAOS-14387: V5 is V4 plus exactly the two release-confidence completeness selections, right after
// releaseConfidence; V4 (filterEmptyReason, CHAOS-14502) is V3 plus filterEmptyReason; every older text stays registered.
func TestTestopsRiskCompletenessDocuments_V5IsV4PlusTheTwoSelections(t *testing.T) {
	for _, older := range []string{registeredTestopsRiskV1Document, registeredTestopsRiskV2Document, registeredTestopsRiskV3Document, registeredTestopsRiskV4Document} {
		if strings.Contains(older, "releaseConfidencePartial") || strings.Contains(older, "releaseConfidenceUnknownFactors") {
			t.Fatal("an older text selects a completeness field")
		}
	}
	var kept []string
	selected := 0
	for _, line := range strings.Split(registeredTestopsRiskV5Document, "\n") {
		switch strings.TrimSpace(line) {
		case "releaseConfidencePartial", "releaseConfidenceUnknownFactors":
			selected++
			continue
		}
		kept = append(kept, line)
	}
	if selected != 2 {
		t.Fatalf("V5 selects the completeness fields %d times, want 2", selected)
	}
	if got := strings.Join(kept, "\n"); got != registeredTestopsRiskV4Document {
		t.Errorf("V5 less the completeness selections is not V4:\n%s", got)
	}
	if !strings.Contains(registeredTestopsRiskV5Document, "    releaseConfidence\n    releaseConfidencePartial\n    releaseConfidenceUnknownFactors\n    qualityDragHours\n") {
		t.Error("the completeness selections are not right after releaseConfidence")
	}
	const line = "    filterEmptyReason\n"
	if strings.Contains(registeredTestopsRiskV3Document, "filterEmptyReason") || strings.Replace(registeredTestopsRiskV4Document, line, "", 1) != registeredTestopsRiskV3Document {
		t.Error("V4 less filterEmptyReason is not V3")
	}
	want := []string{registeredTestopsRiskV1Document, registeredTestopsRiskV2Document, registeredTestopsRiskV3Document, registeredTestopsRiskV4Document, registeredTestopsRiskV5Document}
	got := legacyDigestsByOperation["testopsRisk"]
	if len(got) != len(want) {
		t.Fatalf("legacyDigestsByOperation[testopsRisk] = %v, want five digests", got)
	}
	for i, text := range want {
		if got[i] != digestHex(text) {
			t.Errorf("legacyDigestsByOperation[testopsRisk][%d] = %s, want %s", i, got[i], digestHex(text))
		}
	}
}

// CHAOS-14847: the current text is V5 plus exactly the testReportCompleteness selection, right after filterEmptyReason; V5 stays registered.
func TestTestopsRiskReportCompletenessDocuments_CurrentIsV5PlusTheSelection(t *testing.T) {
	if strings.Contains(registeredTestopsRiskV5Document, "testReportCompleteness") {
		t.Fatal("V5 selects testReportCompleteness")
	}
	const block = "    testReportCompleteness {\n      reportRuns\n      partialRuns\n      unmarkedRuns\n      unmeasuredDays\n      __typename\n    }\n"
	const after = "    filterEmptyReason\n" + block
	if strings.Count(registeredTestopsRiskDocument, after) != 1 {
		t.Fatal("the current text does not select testReportCompleteness right after filterEmptyReason")
	}
	if got := strings.Replace(registeredTestopsRiskDocument, block, "", 1); got != registeredTestopsRiskV5Document {
		t.Errorf("the current text less the selection is not V5:\n%s", got)
	}
	if digestHex(registeredTestopsRiskDocument) == digestHex(registeredTestopsRiskV5Document) {
		t.Error("the current and the V5 text have the same digest: nothing would be dual-accepted")
	}
}
