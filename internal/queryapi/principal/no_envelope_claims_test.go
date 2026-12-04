package principal

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// envelopeClaimSchemaMarks are the retired envelope's claim schema: its Claims type and the entitlement claims ACP-ADR-07
// decision 2 removes (CHAOS-13297).
var envelopeClaimSchemaMarks = []string{"type Claims struct", "SupportedSchemaVersion", `json:"tier"`, `json:"licensed_features"`}

func envelopeClaimSchemaHits(name, source string) []string {
	var hits []string
	for _, mark := range envelopeClaimSchemaMarks {
		if strings.Contains(source, mark) {
			hits = append(hits, name+": "+mark)
		}
	}
	return hits
}

func TestPrincipalPackageHoldsNoEnvelopeClaimSchema(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no Go source read (%v): the check would be vacuous", err)
	}
	var hits []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		hits = append(hits, envelopeClaimSchemaHits(file, string(raw))...)
	}
	if len(hits) > 0 {
		t.Fatalf("the retired envelope claim schema is still in the package:\n%s", strings.Join(hits, "\n"))
	}
}

func TestTheEnvelopeClaimSchemaCheckSeesEachMark(t *testing.T) {
	for _, mark := range envelopeClaimSchemaMarks {
		if got := envelopeClaimSchemaHits("probe.go", "package p\n"+mark+"\n"); len(got) != 1 {
			t.Errorf("planted %q: got %v, want one hit", mark, got)
		}
	}
	if got := envelopeClaimSchemaHits("clean.go", "package p\ntype EdgeClaims struct{}\n"); len(got) != 0 {
		t.Errorf("clean source reported %v", got)
	}
}
