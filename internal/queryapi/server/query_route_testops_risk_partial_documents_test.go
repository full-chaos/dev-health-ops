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
