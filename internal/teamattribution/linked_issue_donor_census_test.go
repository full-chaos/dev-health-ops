package teamattribution

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// linkedIssueDonorGates are the inheritable-relationship gates: a function that reads one walks dependency edges
// to a donor.
var linkedIssueDonorGates = map[string]bool{
	"GithubWorkItemDerivationInheritableRelationships": true,
}

const (
	donorGateRead     = "reads a donor gate"
	donorGateNoCall   = "gate read without LinkedIssueDonorRefusal"
	donorGateCopyKind = "copy of an inheritable-relationship gate"
)

// linkedIssueDonorRule counts, over every production Go file of the module, each function that reads a gate (and
// each that does so without calling LinkedIssueDonorRefusal) and each relationship map literal outside the gates'
// own declarations.
var linkedIssueDonorRule = astcensus.Rule{
	Dirs: []string{"."},
	Skip: func(rel string) bool {
		parts := strings.Split(rel, "/")
		if parts[0] == "third_party" || parts[0] == "node_modules" {
			return true
		}
		for _, dir := range parts[:len(parts)-1] {
			if strings.HasPrefix(dir, ".") {
				return true
			}
		}
		return false
	},
	MinFiles: 500,
	Match:    matchLinkedIssueDonor,
}

func matchLinkedIssueDonor(_ *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.FuncDecl:
		if n.Body == nil {
			return nil
		}
		var readsGate, callsRefusal bool
		ast.Inspect(n.Body, func(node ast.Node) bool {
			if ident, ok := node.(*ast.Ident); ok {
				readsGate = readsGate || linkedIssueDonorGates[ident.Name]
				callsRefusal = callsRefusal || ident.Name == "LinkedIssueDonorRefusal"
			}
			return true
		})
		switch {
		case !readsGate:
			return nil
		case callsRefusal:
			return []string{donorGateRead}
		}
		return []string{donorGateRead, donorGateNoCall}
	case *ast.CompositeLit:
		if linkedIssueRelationshipMap(n) && outsideGateDeclaration(stack) {
			return []string{donorGateCopyKind}
		}
	}
	return nil
}

// outsideGateDeclaration reports whether the literal at the top of stack sits in a function body or a package-level
// var or const that is not itself a gate.
func outsideGateDeclaration(stack []ast.Node) bool {
	if len(stack) < 3 {
		return false
	}
	switch decl := stack[1].(type) {
	case *ast.FuncDecl:
		body, ok := stack[2].(*ast.BlockStmt)
		return ok && body == decl.Body
	case *ast.GenDecl:
		value, ok := stack[2].(*ast.ValueSpec)
		return ok && !(len(value.Names) == 1 && linkedIssueDonorGates[value.Names[0].Name])
	}
	return false
}

// linkedIssueRelationshipMap reports whether a literal keys "relates_to" and "external_issue_key": a copy of a
// gate.
func linkedIssueRelationshipMap(literal *ast.CompositeLit) bool {
	keys := map[string]bool{}
	for _, element := range literal.Elts {
		pair, ok := element.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := pair.Key.(*ast.BasicLit); ok && key.Kind == token.STRING {
			keys[strings.Trim(key.Value, "\"`")] = true
		}
	}
	return keys["relates_to"] && keys["external_issue_key"]
}

// linkedIssueDonorRows are the walks that read a gate: the ones that take a team from a donor and call
// LinkedIssueDonorRefusal, and the exemptions, which read a gate but take no team from a donor.
var linkedIssueDonorRows = map[string]astcensus.Row{
	astcensus.Key("internal/teamattribution/cascade.go", "GithubWorkItemDerivationContext.BuildLinkedIssueIndexFromRows", donorGateRead): {
		Count: 1, Why: "takes a team from a donor and calls LinkedIssueDonorRefusal",
	},
	astcensus.Key("internal/teamattribution/cascade.go", "GithubWorkItemDerivationContext.LinkedIssueDonorRefusalCounts", donorGateRead): {
		Count: 1, Why: "counts the donor targets LinkedIssueDonorRefusal refuses, over the edges the cascade evaluates; no team read",
	},
	astcensus.Key("internal/jobs/metrics/remaining/work_item_attribution_donor_change.go", "donorChangedDependents", donorGateRead): {
		Count: 1, Why: "takes a team from a donor and calls LinkedIssueDonorRefusal",
	},
	astcensus.Key("internal/providersync/team_repo_ownership_derivation.go", "buildDonorTeamIDResolver", donorGateRead): {
		Count: 1, Why: "takes a team from a donor and calls LinkedIssueDonorRefusal",
	},
	astcensus.Key("internal/jobs/metrics/remaining/work_item_attribution_native_clickhouse.go", "workItemAttributionDonorTargets", donorGateRead): {
		Count: 1, Why: "loads the donor targets' rows; the team is decided by BuildLinkedIssueIndexFromRows",
	},
	astcensus.Key("internal/jobs/metrics/remaining/work_item_attribution_native_clickhouse.go", "workItemAttributionDonorTargets", donorGateNoCall): {
		Count: 1, Why: "loads the donor targets' rows; the team is decided by BuildLinkedIssueIndexFromRows",
	},
	astcensus.Key("internal/jobs/metrics/remaining/work_item_attribution_native_clickhouse.go", "WorkItemAttributionExecutor.loadInheritableDependencySourcesTargeting", donorGateRead): {
		Count: 1, Why: "scope expansion: the sources of edges to a changed item, no team read",
	},
	astcensus.Key("internal/jobs/metrics/remaining/work_item_attribution_native_clickhouse.go", "WorkItemAttributionExecutor.loadInheritableDependencySourcesTargeting", donorGateNoCall): {
		Count: 1, Why: "scope expansion: the sources of edges to a changed item, no team read",
	},
	astcensus.Key("internal/teamattribution/cascade.go", "LatestDependencyEdgeWins", donorGateRead): {
		Count: 1, Why: "edge tie rule (latest edge per pair, an inheritable type wins a tie); no donor or team read",
	},
	astcensus.Key("internal/teamattribution/cascade.go", "LatestDependencyEdgeWins", donorGateNoCall): {
		Count: 1, Why: "edge tie rule (latest edge per pair, an inheritable type wins a tie); no donor or team read",
	},
}

// TestEveryLinkedIssueDonorWalkCallsTheDonorRefusal holds every Go walk that takes a team from a dependency donor
// to the one donor rule, LinkedIssueDonorRefusal: the cascade, the donor-change backstop and the
// team_repo_ownership derivation. A function that reads an inheritable-relationship gate is a donor walk: it calls
// the predicate or is a named exemption.
func TestEveryLinkedIssueDonorWalkCallsTheDonorRefusal(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, linkedIssueDonorRule, linkedIssueDonorRows)
}

// linkedIssueDonorPlantProblems writes files under a temp module root and returns the problems of the real rule
// and rows there; rows of files not written show as stale.
func linkedIssueDonorPlantProblems(t *testing.T, files map[string][]byte) []string {
	t.Helper()
	root := t.TempDir()
	for rel, content := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := linkedIssueDonorRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, linkedIssueDonorRows)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

func requireDonorProblem(t *testing.T, files map[string][]byte, key string) {
	t.Helper()
	want := key + ": found 1, no row"
	if problems := linkedIssueDonorPlantProblems(t, files); !containsString(problems, want) {
		t.Fatalf("problems %q, want %q", problems, want)
	}
}

func requireNoDonorProblem(t *testing.T, files map[string][]byte, key string) {
	t.Helper()
	for _, problem := range linkedIssueDonorPlantProblems(t, files) {
		if strings.HasPrefix(problem, key+":") {
			t.Fatalf("problem %q for the unmutated source", problem)
		}
	}
}

// Red pairs: the census fails when one donor site drops the call, when a new walk reads a gate without it, and
// when a walk copies a gate. Each has a green half: the unmutated source has no problem for that key.
func TestLinkedIssueDonorCensusRedPairs(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	read := func(rel string) []byte {
		t.Helper()
		content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		return content
	}
	sites := 0
	for rowKey := range linkedIssueDonorRows {
		withoutKey := strings.TrimSuffix(rowKey, "|"+donorGateRead) + "|" + donorGateNoCall
		if !strings.HasSuffix(rowKey, "|"+donorGateRead) {
			continue
		}
		if _, exempt := linkedIssueDonorRows[withoutKey]; exempt {
			continue
		}
		sites++
		rel, rest, _ := strings.Cut(rowKey, " ")
		qualified, _, _ := strings.Cut(rest, "|")
		name := qualified[strings.LastIndex(qualified, ".")+1:]
		t.Run("drop the call in "+name, func(t *testing.T) {
			content := read(rel)
			requireDonorProblem(t, map[string][]byte{rel: dropDonorRefusalIn(t, rel, content, name)}, withoutKey)
			requireNoDonorProblem(t, map[string][]byte{rel: content}, withoutKey)
		})
	}
	if sites == 0 {
		t.Fatal("no donor site row: the pairs measured nothing")
	}
	t.Run("a new walk without the call", func(t *testing.T) {
		const rel = "internal/fake/walk.go"
		walk := []byte("package fake\n\nimport \"github.com/full-chaos/dev-health-ops/internal/teamattribution\"\n\n" +
			"func newDonorWalk(kind string) bool {\n\treturn teamattribution.GithubWorkItemDerivationInheritableRelationships[kind]\n}\n")
		calling := []byte("package fake\n\nimport \"github.com/full-chaos/dev-health-ops/internal/teamattribution\"\n\n" +
			"func newDonorWalk(kind string) bool {\n\t_ = teamattribution.LinkedIssueDonorRefusal\n" +
			"\treturn teamattribution.GithubWorkItemDerivationInheritableRelationships[kind]\n}\n")
		key := astcensus.Key(rel, "newDonorWalk", donorGateNoCall)
		requireDonorProblem(t, map[string][]byte{rel: walk}, key)
		requireNoDonorProblem(t, map[string][]byte{rel: calling}, key)
	})
	t.Run("the repository-ownership copy of the gate put back", func(t *testing.T) {
		const rel = "internal/providersync/team_repo_ownership_derivation.go"
		content := read(rel)
		planted := append(append([]byte{}, content...), []byte("\nvar teamRepoOwnershipInheritableRelationshipTypes = map[string]bool{\n"+
			"\t\"relates_to\": true, \"relates\": true, \"duplicates\": true, \"external_issue_key\": true,\n}\n")...)
		key := astcensus.Key(rel, "<decl>", donorGateCopyKind)
		requireDonorProblem(t, map[string][]byte{rel: planted}, key)
		requireNoDonorProblem(t, map[string][]byte{rel: content}, key)
	})
	t.Run("a copied gate", func(t *testing.T) {
		const rel = "internal/fake/walk.go"
		walk := []byte("package fake\n\nvar inheritable = map[string]bool{\"relates_to\": true, \"external_issue_key\": true}\n")
		single := []byte("package fake\n\nvar inheritable = map[string]bool{\"relates_to\": true}\n")
		key := astcensus.Key(rel, "<decl>", donorGateCopyKind)
		requireDonorProblem(t, map[string][]byte{rel: walk}, key)
		requireNoDonorProblem(t, map[string][]byte{rel: single}, key)
	})
}

// dropDonorRefusalIn renames every LinkedIssueDonorRefusal identifier inside function name of content.
func dropDonorRefusalIn(t *testing.T, rel string, content []byte, name string) []byte {
	t.Helper()
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, rel, content, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != name || fn.Body == nil {
			continue
		}
		start, end := fileSet.Position(fn.Body.Pos()).Offset, fileSet.Position(fn.Body.End()).Offset
		body := bytes.ReplaceAll(content[start:end], []byte("LinkedIssueDonorRefusal("), []byte("linkedIssueDonorRefusalDropped("))
		if bytes.Equal(body, content[start:end]) {
			t.Fatalf("%s: %s has no LinkedIssueDonorRefusal call to drop", rel, name)
		}
		return append(append(append([]byte{}, content[:start]...), body...), content[end:]...)
	}
	t.Fatalf("%s: no func %s", rel, name)
	return nil
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
