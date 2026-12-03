package server

import (
	"os"
	"path/filepath"
	"testing"
)

// CHAOS-8001: the first text of aiAttributedPrs, aiImpactSummary and capacityForecast is no longer registered.
// The fixtures keep those texts as bytes: they are what the frozen edge oracle sends and declares refused.
func readRemovedText(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", dir, name))
	if err != nil {
		t.Fatalf("read %s/%s: %v", dir, name, err)
	}
	return string(data)
}

func removedTexts(t *testing.T) map[string]struct{ operation, text string } {
	t.Helper()
	return map[string]struct{ operation, text string }{
		"aiAttributedPrs first text":  {"aiAttributedPrs", readRemovedText(t, "wire_capture", "aiattributedprs_v1_captured.graphql")},
		"aiImpactSummary first text":  {"aiImpactSummary", readRemovedText(t, "wire_capture", "aiimpactsummary_v1_captured.graphql")},
		"capacityForecast first text": {"capacityForecast", readRemovedText(t, "wire_form", "capacityForecast.v1.graphql")},
	}
}

func TestLegacyRemoved_OldTextIsRefused(t *testing.T) {
	byDigest, err := buildOperationByDigest(
		map[string]string{
			"aiAttributedPrs":  digestHex(registeredAiAttributedPrsDocument),
			"aiImpactSummary":  digestHex(registeredAiImpactSummaryDocument),
			"capacityForecast": digestHex(registeredCapacityForecastDocument),
		},
		map[string][]string{
			"aiAttributedPrs":  legacyDigestsByOperation["aiAttributedPrs"],
			"aiImpactSummary":  legacyDigestsByOperation["aiImpactSummary"],
			"capacityForecast": legacyDigestsByOperation["capacityForecast"],
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range removedTexts(t) {
		if op, ok := operationForDocument(c.text, byDigest); ok {
			t.Errorf("%s still resolves to %q: it must be a digest miss", name, op)
		}
	}
}

func TestLegacyRemoved_CurrentAndLaterLegacyTextsStillResolve(t *testing.T) {
	byDigest, err := buildOperationByDigest(
		map[string]string{
			"aiAttributedPrs":  digestHex(registeredAiAttributedPrsDocument),
			"aiImpactSummary":  digestHex(registeredAiImpactSummaryDocument),
			"capacityForecast": digestHex(registeredCapacityForecastDocument),
		},
		map[string][]string{"capacityForecast": legacyDigestsByOperation["capacityForecast"]},
	)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct{ operation, text string }{
		"aiAttributedPrs current":  {"aiAttributedPrs", registeredAiAttributedPrsDocument},
		"aiImpactSummary current":  {"aiImpactSummary", registeredAiImpactSummaryDocument},
		"capacityForecast current": {"capacityForecast", registeredCapacityForecastDocument},
		"capacityForecast V2":      {"capacityForecast", registeredCapacityForecastV2Document},
		"capacityForecast V3":      {"capacityForecast", registeredCapacityForecastV3Document},
	} {
		if op, ok := operationForDocument(c.text, byDigest); !ok || op != c.operation {
			t.Errorf("%s resolves to %q, %v; want %s, true", name, op, ok, c.operation)
		}
	}
	if got := legacyDigestsByOperation["capacityForecast"]; len(got) != 2 ||
		got[0] != digestHex(registeredCapacityForecastV2Document) || got[1] != digestHex(registeredCapacityForecastV3Document) {
		t.Errorf("legacyDigestsByOperation[capacityForecast] = %v, want the V2 and the V3 digest", got)
	}
	for _, operation := range []string{"aiAttributedPrs", "aiImpactSummary"} {
		if got, listed := legacyDigestsByOperation[operation]; listed {
			t.Errorf("legacyDigestsByOperation lists %q = %v: it keeps one text", operation, got)
		}
	}
}
