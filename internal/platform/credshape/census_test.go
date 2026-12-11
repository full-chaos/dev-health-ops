package credshape

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
)

const modulePath = "github.com/full-chaos/dev-health-ops"

func repoRoot(t testing.TB) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// Detectors that redact or sanitize text for logs and error strings. They do
// not refuse a value and use their own shape sets; each is listed with the
// reason it is not this detector.
var redactionDetectors = map[string]astcensus.Row{
	astcensus.Key("internal/platform/logging/text.go", "<decl>", kind): {
		Count: 4, Why: "log redaction, own vendor-key set",
	},
	astcensus.Key("internal/platform/errortext/matchers.go", "<decl>", kind): {
		Count: 7, Why: "error text redaction",
	},
	astcensus.Key("internal/jobs/investment/categorize/errors.go", "<decl>", kind): {
		Count: 1, Why: "LLM error text redaction",
	},
	astcensus.Key("internal/testsupport/venueoracle/golden_tokens.go", "init", kind): {
		Count: 11, Why: "frozen-oracle golden token check",
	},
	astcensus.Key("internal/testsupport/venueoracle/golden_tokens.go", "jwtParts", kind): {
		Count: 1, Why: "frozen-oracle golden token check",
	},
	astcensus.Key("internal/testsupport/credentialshapes/credentialshapes.go", "Shapes", kind): {
		Count: 76, Why: "fixtures the text redactors are proven on",
	},
	astcensus.Key("internal/testsupport/credentialshapes/credentialshapes.go", "Negatives", kind): {
		Count: 9, Why: "fixtures the text redactors are proven on",
	},
	astcensus.Key("internal/testsupport/sessionscenario/sessionscenario.go", "<decl>", kind): {
		Count: 1, Why: "session scenario helper, JWT text pattern",
	},
}

func credentialShapeRule(prefixes []string) astcensus.Rule {
	// A provider prefix is a token only at the start of a literal or after a
	// regexp boundary; "eyJ" and a PEM header are not parts of ordinary words.
	anywhere := []string{"eyJ", "-----BEGIN"}
	return astcensus.Rule{
		Dirs:     []string{"internal", "cmd"},
		Skip:     func(rel string) bool { return strings.HasPrefix(rel, "internal/platform/credshape/") },
		MinFiles: 1000,
		Match: func(_ *ast.File, stack []ast.Node) []string {
			lit, ok := stack[len(stack)-1].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return nil
			}
			text, err := strconv.Unquote(lit.Value)
			if err != nil {
				return nil
			}
			for _, needle := range anywhere {
				if strings.Contains(text, needle) {
					return []string{kind}
				}
			}
			for _, prefix := range prefixes {
				if strings.HasPrefix(text, prefix) || strings.Contains(text, `\b`+prefix) ||
					strings.Contains(text, "|"+prefix) || strings.Contains(text, "(?:"+prefix) {
					return []string{kind}
				}
			}
			return nil
		},
	}
}

const kind = "literal credential shape"

func shapePrefixes(t testing.TB) []string {
	t.Helper()
	var prefixes []string
	for _, shape := range defaultScanner(t).Shapes() {
		prefixes = append(prefixes, shape.Prefix)
	}
	return prefixes
}

func TestOneCredentialShapeImplementation(t *testing.T) {
	astcensus.Check(t, repoRoot(t), credentialShapeRule(shapePrefixes(t)), redactionDetectors)
}

func TestCredentialShapeCensusNamesAPlantedLiteralAndAStaleRow(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "x")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "cmd"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package x\n\nfunc Planted() string {\n\tconst pem = \"-----BEGIN PRIVATE KEY-----\"\n\treturn pem\n}\n"
	if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	gone := astcensus.Key("internal/gone/gone.go", "Gone", kind)
	rows := map[string]astcensus.Row{gone: {Count: 1, Why: "a site that is gone"}}
	rule := credentialShapeRule(nil)
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, rows)
	if err != nil {
		t.Fatal(err)
	}
	planted := astcensus.Key("internal/x/x.go", "Planted", kind)
	if len(problems) != 2 {
		t.Fatalf("problems = %q, want exactly 2", problems)
	}
	want := map[string]string{planted: "no row", gone: "matches no site"}
	for key, text := range want {
		ok := false
		for _, problem := range problems {
			ok = ok || (strings.Contains(problem, key) && strings.Contains(problem, text))
		}
		if !ok {
			t.Errorf("no problem names %q with %q in %q", key, text, problems)
		}
	}
}

func TestCredshapeImportsNothingFromCigates(t *testing.T) {
	root := repoRoot(t)
	seen := map[string]bool{}
	var visit func(dir string, chain []string)
	visit = func(dir string, chain []string) {
		if seen[dir] {
			return
		}
		seen[dir] = true
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("%s: %v", dir, err)
		}
		fset := token.NewFileSet()
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
				continue
			}
			file, err := parser.ParseFile(fset, filepath.Join(dir, entry.Name()), nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			for _, spec := range file.Imports {
				path, _ := strconv.Unquote(spec.Path.Value)
				if !strings.HasPrefix(path, modulePath+"/") {
					continue
				}
				rel := strings.TrimPrefix(path, modulePath+"/")
				if strings.HasPrefix(rel, "internal/cigates") {
					t.Errorf("credshape reaches %s via %v", rel, append(chain, rel))
					continue
				}
				visit(filepath.Join(root, filepath.FromSlash(rel)), append(chain, rel))
			}
		}
	}
	visit(filepath.Join(root, "internal", "platform", "credshape"), nil)
}
