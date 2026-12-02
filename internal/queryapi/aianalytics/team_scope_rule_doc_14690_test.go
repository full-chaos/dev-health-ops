package aianalytics

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// teamScopeRuleDoc names, per team-scoped AI analytics read, the rule that picks its repositories: O (owned
// repositories at the request) or L (the stored per-owner-team row). One rule for all reads is a named limit.
const teamScopeRuleDoc = "../../../docs/contribute/architecture/team-attribution.md"

const teamScopeRuleHeading = "**The AI analytics team scope uses repository ownership, not patterns.**"

// teamScopedReads lists the exported functions of a file that take a team scope: a parameter typed as the scope
// input (model.AIScopeInput or model.AIAttributionScopeInput) that carries a TeamID.
func teamScopedReads(file *ast.File) []string {
	var reads []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || !fn.Name.IsExported() {
			continue
		}
		for _, field := range fn.Type.Params.List {
			star, ok := field.Type.(*ast.StarExpr)
			if !ok {
				continue
			}
			sel, ok := star.X.(*ast.SelectorExpr)
			if ok && (sel.Sel.Name == "AIScopeInput" || sel.Sel.Name == "AIAttributionScopeInput") {
				reads = append(reads, fn.Name.Name)
				break
			}
		}
	}
	return reads
}

// readsWithoutRule returns the reads that no line of the doc paragraph names in backticks with a rule: "rule O"
// or "rule L"; a read that is mixed must name both.
func readsWithoutRule(paragraph string, reads []string, mixed map[string]bool) []string {
	rule := regexp.MustCompile(`\brule ([OL])\b`)
	var missing []string
	for _, read := range reads {
		found := false
		for _, line := range strings.Split(paragraph, "\n") {
			if !strings.Contains(line, "`"+read+"`") {
				continue
			}
			got := map[string]bool{}
			for _, m := range rule.FindAllStringSubmatch(line, -1) {
				got[m[1]] = true
			}
			if mixed[read] {
				found = got["O"] && got["L"]
			} else {
				found = len(got) > 0
			}
			if found {
				break
			}
		}
		if !found {
			missing = append(missing, read)
		}
	}
	sort.Strings(missing)
	return missing
}

// The red pair: a read with a team scope and no doc line is named; a read with a rule line passes; a function
// without a scope input is not a read.
func TestTeamScopedAIReadDetectorRedPair(t *testing.T) {
	files := parseSources(t, map[string]string{"fixture.go": `package p
func PlantedUnnamedRead(ctx context.Context, client QueryClient, orgID string, in *model.AIScopeInput) error { return nil }
func NamedRead(ctx context.Context, client QueryClient, orgID string, in *model.AIAttributionScopeInput) error { return nil }
func NoScope(ctx context.Context, orgID string) error { return nil }
func lowerRead(in *model.AIScopeInput) {}
`})
	reads := teamScopedReads(files[0])
	sort.Strings(reads)
	if strings.Join(reads, ",") != "NamedRead,PlantedUnnamedRead" {
		t.Fatalf("fixture reads = %v, want [NamedRead PlantedUnnamedRead]", reads)
	}
	doc := "> - `NamedRead` (aiNamed): rule O.\n> - `NoScope`: rule L.\n"
	if got := readsWithoutRule(doc, reads, nil); len(got) != 1 || got[0] != "PlantedUnnamedRead" {
		t.Fatalf("fixture without a doc line: unnamed = %v, want [PlantedUnnamedRead]", got)
	}
	if got := readsWithoutRule("> - `NamedRead` has no rule word.\n", []string{"NamedRead"}, nil); len(got) != 1 {
		t.Fatalf("a line without a rule: unnamed = %v, want [NamedRead]", got)
	}
	if got := readsWithoutRule("> - `Mixed`: rule L.\n", []string{"Mixed"}, map[string]bool{"Mixed": true}); len(got) != 1 {
		t.Fatalf("a mixed read naming one rule: unnamed = %v, want [Mixed]", got)
	}
}

// The census: every team-scoped read of the package is named in the doc with its rule.
func TestEveryTeamScopedAIReadNamesItsRuleInTheDoc(t *testing.T) {
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var reads []string
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		reads = append(reads, teamScopedReads(f)...)
	}
	sort.Strings(reads)
	want := []string{"AiOpportunities", "AttributedPrs", "AttributionOverview", "Comparison", "FlowOpportunities", "GovernanceSummary", "ImpactSummary", "ReviewLoad", "RiskBreakdown"}
	if strings.Join(reads, ",") != strings.Join(want, ",") {
		t.Fatalf("team-scoped reads = %v, want %v: name a new read in the doc, then in this list", reads, want)
	}
	raw, err := os.ReadFile(teamScopeRuleDoc)
	if err != nil {
		t.Fatal(err)
	}
	doc := string(raw)
	start := strings.Index(doc, teamScopeRuleHeading)
	if start < 0 {
		t.Fatalf("%s: no paragraph %q", teamScopeRuleDoc, teamScopeRuleHeading)
	}
	paragraph := doc[start:]
	if end := strings.Index(paragraph, "\n\n> **"); end > 0 {
		paragraph = paragraph[:end]
	}
	for _, read := range readsWithoutRule(paragraph, reads, map[string]bool{"ReviewLoad": true}) {
		t.Errorf("%s: the doc paragraph does not name %s with its rule (rule O or rule L)", teamScopeRuleDoc, read)
	}
}
