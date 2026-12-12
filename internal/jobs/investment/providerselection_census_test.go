package investment

import (
	"go/ast"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
)

const providerLiteralKind = `literal "LLM_PROVIDER"`

var providerSelectionNames = map[string]bool{
	"categorize.ResolveProviderKind":                    true,
	"-.ResolveProviderKind":                             true,
	"-.ResolveProviderKindForOrg":                       true,
	"-.ResolveTextProviderKindForOrg":                   true,
	"categorize.ResolveTextProviderKind":                true,
	"categorize.ResolveTextProviderKindForOrg":          true,
	"investmentexplain.ResolveProviderKindForOrg":       true,
	"categorize.NewTypeSafeClientFromEnvWithHTTPClient": true,
	"categorize.NewTypeSafeClientFromEnv":               true,
	"categorize.NewTypeSafeClient":                      true,
}

var providerSelectionRule = astcensus.Rule{
	Dirs:         []string{"cmd", "internal"},
	KeepTestdata: true,
	MinFiles:     1000,
	Match:        matchProviderSelection,
}

// matchProviderSelection counts each reference once, called or held as a value (f := categorize.NewTypeSafeClient).
func matchProviderSelection(_ *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.SelectorExpr:
		if pkg, ok := ast.Unparen(n.X).(*ast.Ident); ok {
			if kind := pkg.Name + "." + n.Sel.Name; providerSelectionNames[kind] {
				return []string{kind}
			}
		}
	case *ast.Ident:
		if kind := "-." + n.Name; providerSelectionNames[kind] && !isNameNotReference(stack, n) {
			return []string{kind}
		}
	case *ast.BasicLit:
		if n.Kind == token.STRING {
			if value, err := strconv.Unquote(n.Value); err == nil && strings.Contains(value, "LLM_PROVIDER") && !strings.Contains(value, " ") {
				return []string{providerLiteralKind}
			}
		}
	}
	return nil
}

// isNameNotReference is true for an identifier that is a declared name, the Sel of a selector or a keyed field.
func isNameNotReference(stack []ast.Node, id *ast.Ident) bool {
	switch p := stack[len(stack)-2].(type) {
	case *ast.SelectorExpr:
		return p.Sel == id
	case *ast.FuncDecl:
		return p.Name == id
	case *ast.Field:
		return slices.Contains(p.Names, id)
	case *ast.ValueSpec:
		return slices.Contains(p.Names, id)
	case *ast.KeyValueExpr:
		return p.Key == id
	}
	return false
}

var providerSelectionRows = map[string]astcensus.Row{
	astcensus.Key("internal/jobs/investment/nativeexecutor.go", "resolveProviderFromEnv", "categorize.ResolveProviderKind"): {
		Count: 1, Why: "the investment worker serves from the decision adapter on purpose",
	},
	astcensus.Key("internal/jobs/investment/categorize/providerkind.go", "ResolveProviderKind", "-.ResolveProviderKindForOrg"): {
		Count: 1, Why: "the raw resolution that gives the decision kind",
	},
	astcensus.Key("internal/jobs/investment/categorize/providerkind.go", "ResolveTextProviderKindForOrg", "-.ResolveProviderKindForOrg"): {
		Count: 1, Why: "the text resolution starts from the raw resolution and never gives the decision kind for the platform default",
	},
	astcensus.Key("internal/jobs/investment/categorize/providerkind.go", "ResolveTextProviderKind", "-.ResolveTextProviderKindForOrg"): {
		Count: 1, Why: "the platform-wide text resolution is the org one with no org",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider.go", "CompleteInvestmentMixExplanation", "categorize.ResolveTextProviderKind"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider.go", "IsLLMAvailable", "categorize.ResolveTextProviderKind"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider.go", "ResolveUnsupportedProviderKind", "categorize.ResolveTextProviderKind"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider_org.go", "CompleteInvestmentMixExplanationForOrg", "categorize.ResolveTextProviderKindForOrg"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider_org.go", "CompleteWorkUnitExplanationForOrg", "categorize.ResolveTextProviderKindForOrg"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider_org.go", "IsLLMAvailableForOrg", "categorize.ResolveTextProviderKindForOrg"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider_org.go", "ResolveProviderKindForOrg", "categorize.ResolveTextProviderKindForOrg"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/investmentexplain/provider_org.go", "ResolveUnsupportedProviderKindForOrg", "categorize.ResolveTextProviderKindForOrg"): {
		Count: 1, Why: "text reader: explanation route, never the decision kind",
	},
	astcensus.Key("internal/queryapi/server/workunit_explain_route.go", "newWorkUnitExplainHandler", "investmentexplain.ResolveProviderKindForOrg"): {
		Count: 1, Why: "the work unit explain route resolves the text provider through investmentexplain",
	},
	astcensus.Key("internal/jobs/investment/nativeexecutor.go", "NativeExecutor.servedFromEnv", "categorize.NewTypeSafeClientFromEnvWithHTTPClient"): {
		Count: 1, Why: "the served backend",
	},
	astcensus.Key("internal/jobs/investment/nativeexecutor.go", "NativeExecutor.shadowFromEnv", "categorize.NewTypeSafeClientFromEnvWithHTTPClient"): {
		Count: 1, Why: "the shadow phase",
	},
	astcensus.Key("internal/jobs/investment/categorize/providerkind.go", "platformProviderEnv", providerLiteralKind): {
		Count: 1, Why: "the selection itself",
	},
	astcensus.Key("internal/llmbudget/llmbudget.go", "DefaultModel", providerLiteralKind): {
		Count: 1, Why: "applies the generic LLM_MODEL to a provider only when LLM_PROVIDER names that same provider",
	},
	astcensus.Key("internal/llmbudget/llmbudget.go", "PlatformLookup", providerLiteralKind): {
		Count: 1, Why: "answers LLM_PROVIDER with the text provider a call runs by default; a decision kind names no text provider, so the keys decide",
	},
	astcensus.Key("internal/queryapi/server/workunit_explain_route.go", "missingLLMProviderDetail", providerLiteralKind): {
		Count: 1, Why: "names the variable only in an error hint",
	},
}

// The census of every reader of the LLM provider selection (CHAOS-8874).
//
// LLM_PROVIDER=typesafe selects the decision backend, which writes no text. One
// value now reaches every reader of the provider selection, so each reader is
// listed here with what it does with the decision kind, and a new reader fails
// this test until it is listed on purpose:
//
//   - the raw resolution (categorize.ResolveProviderKind / ResolveProviderKindForOrg)
//     gives the decision kind. Its only reader outside package categorize is the
//     investment worker, which serves from the decision adapter on purpose.
//   - every text reader (the two explanation routes, through investmentexplain)
//     uses categorize.ResolveTextProviderKind / ResolveTextProviderKindForOrg,
//     which never gives the decision kind for the platform default.
//   - the literal "LLM_PROVIDER" is read in three places: providerkind.go
//     (the selection), llmbudget (DefaultModel, which applies the generic
//     LLM_MODEL to a provider only when LLM_PROVIDER names that same
//     provider; and PlatformLookup, which answers LLM_PROVIDER with the text
//     provider a call runs by default -- a decision kind names no text
//     provider, so the keys decide, CHAOS-10011); the explain route names it
//     only in an error hint.
//   - the TypeSafe client is built only by the investment worker.
//
// Non-Go files: no Python source, script or CI file reads LLM_PROVIDER; the
// deploy and compose files only pass it to the processes (the root compose
// file and the bigboy overlay to query-api; a values.yaml comment; the bigboy
// cut script's comment). The worker groups get it from ops/.env or the
// platform Secret, outside this repository.
func TestEveryReaderOfTheProviderSelectionIsKnown(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("module root not found at %s: %v", root, err)
	}
	astcensus.Check(t, root, providerSelectionRule, providerSelectionRows)

	// Non-Go sources that could read the variable at run time.
	readers := map[string]bool{}
	for _, top := range []string{"src", "scripts", "ci", "deploy"} {
		_ = filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() {
				return nil
			}
			switch filepath.Ext(path) {
			case ".py", ".sh", ".yml", ".yaml", ".toml":
			default:
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil || !strings.Contains(string(data), "LLM_PROVIDER") {
				return nil
			}
			rel, _ := filepath.Rel(root, path)
			readers[filepath.ToSlash(rel)] = true
			return nil
		})
	}
	if data, err := os.ReadFile(filepath.Join(root, "compose.yml")); err != nil {
		t.Fatal(err)
	} else if strings.Contains(string(data), "LLM_PROVIDER") {
		readers["compose.yml"] = true
	}
	wantReaders := map[string]bool{
		"deploy/helm/dev-health/values.yaml": true, // a comment on query-api envFrom
		"compose.yml":                        true, // passes LLM_PROVIDER to query-api
	}
	if !reflect.DeepEqual(readers, wantReaders) {
		t.Errorf("non-Go files that name LLM_PROVIDER: %v, the census lists %v", readers, wantReaders)
	}
}

func TestProviderSelectionCensusNamesAPlantedReader(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "cmd"), 0o755); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "internal", "x")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := `package x

import "example.com/categorize"

func Planted() {
	_, _ = categorize.NewTypeSafeClient(nil)
	_ = "LLM_PROVIDER"
}
`
	if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := providerSelectionRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key("internal/x/x.go", "Planted", "categorize.NewTypeSafeClient"),
		astcensus.Key("internal/x/x.go", "Planted", providerLiteralKind),
	}
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d", problems, len(keys))
	}
	for _, key := range keys {
		found := false
		for _, problem := range problems {
			found = found || strings.Contains(problem, key)
		}
		if !found {
			t.Errorf("no problem names %q in %q", key, problems)
		}
	}
}

func TestProviderSelectionCensusSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name string
		call string
		kind string
	}{
		{"selector control", "categorize.NewTypeSafeClient(nil)", "categorize.NewTypeSafeClient"},
		{"selector callee", "(categorize.NewTypeSafeClient)(nil)", "categorize.NewTypeSafeClient"},
		{"selector receiver", "(categorize).NewTypeSafeClient(nil)", "categorize.NewTypeSafeClient"},
		{"selector callee and receiver", "((categorize).NewTypeSafeClient)(nil)", "categorize.NewTypeSafeClient"},
		{"ident control", "ResolveProviderKindForOrg(nil)", "-.ResolveProviderKindForOrg"},
		{"ident callee", "(ResolveProviderKindForOrg)(nil)", "-.ResolveProviderKindForOrg"},
		{"unlisted name control", "(categorize).Other(nil)", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "cmd"), 0o755); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(root, "internal", "x")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			src := "package x\n\nfunc Planted() { _ = " + tc.call + " }\n"
			if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := providerSelectionRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.kind == "" {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			key := astcensus.Key("internal/x/x.go", "Planted", tc.kind)
			if len(problems) != 1 || !strings.Contains(problems[0], key) {
				t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
			}
		})
	}
}

func TestProviderSelectionCensusNamesEveryReferenceForm(t *testing.T) {
	for _, tc := range []struct {
		name  string
		src   string
		kind  string
		found int
	}{
		{"selector method value", "func Planted() { f := categorize.NewTypeSafeClient; f(nil) }", "categorize.NewTypeSafeClient", 1},
		{"selector passed value", "func Planted() { use(categorize.NewTypeSafeClientFromEnv) }", "categorize.NewTypeSafeClientFromEnv", 1},
		{"selector call and value", "func Planted() { categorize.NewTypeSafeClient(nil); use(categorize.NewTypeSafeClient) }", "categorize.NewTypeSafeClient", 2},
		{"other package selector value", "func Planted() { use(investmentexplain.ResolveProviderKindForOrg) }", "investmentexplain.ResolveProviderKindForOrg", 1},
		{"ident method value", "func Planted() { f := ResolveProviderKindForOrg; f(nil) }", "-.ResolveProviderKindForOrg", 1},
		{"ident passed value", "func Planted() { use(ResolveProviderKind) }", "-.ResolveProviderKind", 1},
		{"ident call and value", "func Planted() { ResolveProviderKindForOrg(nil); use(ResolveProviderKindForOrg) }", "-.ResolveProviderKindForOrg", 2},
		{"declaration control", "func ResolveProviderKindForOrg() {}", "", 0},
		{"method declaration control", "func (r resolver) ResolveProviderKindForOrg() {}", "", 0},
		{"method call control", "func Planted() { r.ResolveProviderKindForOrg(); use(r.ResolveProviderKindForOrg) }", "", 0},
		{"unlisted selector value control", "func Planted() { use(categorize.Other) }", "", 0},
		{"unlisted ident value control", "func Planted() { use(ResolveOther) }", "", 0},
		{"keyed field control", "var _ = T{ResolveProviderKind: nil}", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "cmd"), 0o755); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(root, "internal", "x")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte("package x\n\n"+tc.src+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := providerSelectionRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.found == 0 {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			want := astcensus.Key("internal/x/x.go", "Planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
