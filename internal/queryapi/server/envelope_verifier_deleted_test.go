package server

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// envelopeVerifierTokens are the names of the deleted envelope verifier: its constructor and type, its JWKS check
// and readiness probe, and its key file setting. No production Go file under internal/ or cmd/ may name one again.
var envelopeVerifierTokens = []string{"GO_API_ENVELOPE_JWKS_PATH", "principal.NewVerifier", "principal.Verifier", "CheckJWKS", `"query_jwks"`}

// envelopeVerifierSettingTokens are the verifier's issuer and audience settings. The edge-token signer still reads
// the same names (internal/signingkey), so they are refused only where query-api reads its settings.
var envelopeVerifierSettingTokens = []string{"GO_API_ENVELOPE_ISSUER", "GO_API_ENVELOPE_AUDIENCE"}

// TestEnvelopeVerifierStaysDeleted fails when the query-api envelope verifier, its readiness probe or its settings
// come back (CHAOS-6759): the envelope class is refused on every plane, so nothing may verify it.
func TestEnvelopeVerifierStaysDeleted(t *testing.T) {
	repo, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(repo, "go.mod")); err != nil {
		t.Fatalf("no go.mod at %s: %v", repo, err)
	}
	var found []string
	files := 0
	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(repo, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			files++
			relative, _ := filepath.Rel(repo, path)
			relative = filepath.ToSlash(relative)
			tokens := envelopeVerifierTokens
			if strings.HasPrefix(relative, "internal/queryapi/") || relative == "internal/platform/config/queryapi_options.go" {
				tokens = append(append([]string{}, envelopeVerifierTokens...), envelopeVerifierSettingTokens...)
			}
			for _, tok := range tokens {
				if strings.Contains(string(raw), tok) {
					found = append(found, relative+": "+tok)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if files < 1000 {
		t.Fatalf("scanned %d production Go files under internal/ and cmd/, want at least 1000: the walk did not happen", files)
	}

	principalDir := filepath.Join(repo, "internal", "queryapi", "principal")
	entries, err := os.ReadDir(principalDir)
	if err != nil {
		t.Fatal(err)
	}
	parsed := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(principalDir, name), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		parsed++
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					if ts, ok := spec.(*ast.TypeSpec); ok && ts.Name.Name == "Verifier" {
						found = append(found, "internal/queryapi/principal/"+name+": type Verifier")
					}
				}
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name.Name == "NewVerifier" {
					found = append(found, "internal/queryapi/principal/"+name+": func NewVerifier")
				}
			}
		}
	}
	if parsed == 0 {
		t.Fatal("parsed no production file of package principal: the declaration check did not happen")
	}

	sort.Strings(found)
	if len(found) > 0 {
		t.Fatalf("the deleted envelope verifier is named again (%d):\n%s", len(found), strings.Join(found, "\n"))
	}
}
