package teamsidentity

import (
	"go/ast"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// A 2xx body read outside providerfoundation's response helpers has no route
// template and no size cap. A non-test file of this package may touch a
// response body only to Close it; reads go through readDiscoveryBody.
var responseNames = map[string]bool{"response": true, "resp": true, "res": true}

const teamsIdentityDir = "internal/api/teamsidentity"

var responseBodyRule = astcensus.Rule{
	Dirs: []string{teamsIdentityDir},
	Skip: func(rel string) bool {
		return strings.Contains(strings.TrimPrefix(rel, teamsIdentityDir+"/"), "/")
	},
	MinFiles: 20,
	Match:    matchResponseBodyTouch,
}

func matchResponseBodyTouch(_ *ast.File, stack []ast.Node) []string {
	body, ok := stack[len(stack)-1].(*ast.SelectorExpr)
	if !ok || body.Sel.Name != "Body" {
		return nil
	}
	ident, ok := ast.Unparen(body.X).(*ast.Ident)
	if !ok || !responseNames[ident.Name] {
		return nil
	}
	up := len(stack) - 2
	for up >= 0 {
		if _, paren := stack[up].(*ast.ParenExpr); !paren {
			break
		}
		up--
	}
	if up >= 0 {
		if parent, ok := stack[up].(*ast.SelectorExpr); ok && parent.Sel.Name == "Close" && ast.Unparen(parent.X) == body {
			return nil
		}
	}
	return []string{"touch " + ident.Name + ".Body"}
}

func TestNoTeamsIdentityResponseBodyReadBypassesTheRouteHelpers(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, responseBodyRule, nil)
}

func responseBodyTouchCount(t *testing.T, source string) int {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, filepath.FromSlash(teamsIdentityDir))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "fixture.go"), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := responseBodyRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	return len(problems)
}

func TestResponseBodyTouchDetectorFlagsRawReads(t *testing.T) {
	for source, want := range map[string]int{
		"io.ReadAll(response.Body)":                        1,
		"io.ReadAll(io.LimitReader(resp.Body, 9))":         1,
		"json.NewDecoder(response.Body).Decode(&v)":        1,
		"io.Copy(&buffer, res.Body)":                       1,
		"reader := response.Body":                          1,
		"response.Body.Close()":                            0,
		"defer response.Body.Close()":                      0,
		"io.ReadAll(reader)":                               0,
		"json.NewDecoder(bytes.NewReader(raw)).Decode(&v)": 0,
		"providerfoundation.ReadResponseBody(response, 9)": 0,
	} {
		file := "package p\n\nfunc f() {\n\t_ = " + source + "\n}\n"
		if strings.HasPrefix(source, "reader :=") || strings.HasPrefix(source, "defer ") || strings.HasSuffix(source, ".Close()") {
			file = "package p\n\nfunc f() {\n\t" + source + "\n}\n"
		}
		if got := responseBodyTouchCount(t, file); got != want {
			t.Errorf("%s: detector counts %d, want %d", source, got, want)
		}
	}
}

func TestResponseBodyTouchDetectorSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		source string
		want   int
	}{
		{"io.ReadAll((resp).Body)", 1},
		{"io.ReadAll(((response)).Body)", 1},
		{"reader := (res).Body", 1},
		{"(response.Body).Close()", 0},
		{"defer (response.Body).Close()", 0},
		{"io.ReadAll((reader).Body)", 0},
	} {
		file := "package p\n\nfunc f() {\n\t_ = " + tc.source + "\n}\n"
		if strings.HasPrefix(tc.source, "reader :=") || strings.HasPrefix(tc.source, "defer ") || strings.HasSuffix(tc.source, ".Close()") {
			file = "package p\n\nfunc f() {\n\t" + tc.source + "\n}\n"
		}
		if got := responseBodyTouchCount(t, file); got != tc.want {
			t.Errorf("%s: detector counts %d, want %d", tc.source, got, tc.want)
		}
	}
}
