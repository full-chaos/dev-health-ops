package server

import (
	"strings"
	"testing"
)

// CHAOS-9400: the current `compoundingRisk` text is the V2 text (the text the web sends
// today) plus the three selections of the 30-day review window after
// `reviewLatencyP90h` in each row's components, and nothing else. Every earlier text stays
// registered as a legacy text of the one operation, so a client still sending V1 or V2 is
// served. The digest of the current text is pinned: the web wire parity gate and the acr
// catalogue read it.
func TestCompoundingRisk_CurrentTextIsV2PlusTheReviewWindow(t *testing.T) {
	const window = "        reviewLatencyP90h\n        mergedPrs30d\n        reviewedPrs30d\n        reviewShare30d\n        __typename\n"
	if !strings.Contains(registeredCompoundingRiskDocument, window) {
		t.Fatal("the current text does not select mergedPrs30d, reviewedPrs30d and reviewShare30d after reviewLatencyP90h")
	}
	if got := strings.Replace(registeredCompoundingRiskDocument, "        mergedPrs30d\n        reviewedPrs30d\n        reviewShare30d\n", "", 1); got != registeredCompoundingRiskV2Document {
		t.Error("the current text without the three window lines is not the V2 text")
	}
	if strings.Contains(registeredCompoundingRiskV2Document, "Prs30d") || strings.Contains(registeredCompoundingRiskV1Document, "Prs30d") {
		t.Error("a legacy text selects the review window; it must be a text from before")
	}
	const want = "a1d32505ceafeb0f1a8c66306591b7fd60d0830bc945ac81ea7df44af8ed8665"
	if got := digestHex(registeredCompoundingRiskDocument); got != want {
		t.Errorf("digest of the current compoundingRisk text = %s, want %s", got, want)
	}
	byDigest, err := buildOperationByDigest(
		map[string]string{"compoundingRisk": digestHex(registeredCompoundingRiskDocument)},
		map[string][]string{"compoundingRisk": legacyDigestsByOperation["compoundingRisk"]},
	)
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"current": registeredCompoundingRiskDocument,
		"V2":      registeredCompoundingRiskV2Document,
		"V1":      registeredCompoundingRiskV1Document,
	} {
		if op, ok := operationForDocument(text, byDigest); !ok || op != "compoundingRisk" {
			t.Errorf("%s text resolves to %q, %v; want compoundingRisk, true", name, op, ok)
		}
	}
}
