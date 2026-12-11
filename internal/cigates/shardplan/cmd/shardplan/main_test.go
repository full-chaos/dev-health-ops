package main

import (
	"bytes"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

const shardplanPath = "github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"

// importDefects names every import of a Go file that is neither the standard library (no dot in its first element) nor,
// when allowShardplan, internal/cigates/shardplan.
func importDefects(name string, src []byte, allowShardplan bool) ([]string, error) {
	f, err := parser.ParseFile(token.NewFileSet(), name, src, parser.ImportsOnly)
	if err != nil {
		return nil, err
	}
	var bad []string
	for _, spec := range f.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, err
		}
		first, _, _ := strings.Cut(path, "/")
		if strings.Contains(first, ".") && !(allowShardplan && path == shardplanPath) {
			bad = append(bad, name+": "+path)
		}
	}
	return bad, nil
}

// The program stays small and cheap to build in every leg: its package imports the standard library and shardplan only,
// and shardplan imports the standard library only, so the program's whole import graph is the standard library and
// shardplan. Test files are not part of the program.
func TestTheProgramImportsTheStandardLibraryAndShardplanOnly(t *testing.T) {
	seen := 0
	for _, dir := range []struct {
		path  string
		allow bool
	}{{".", true}, {filepath.Join("..", ".."), false}} {
		entries, err := os.ReadDir(dir.path)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
				continue
			}
			src, err := os.ReadFile(filepath.Join(dir.path, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			bad, err := importDefects(e.Name(), src, dir.allow)
			if err != nil {
				t.Fatal(err)
			}
			for _, b := range bad {
				t.Errorf("an import outside the standard library and shardplan: %s", b)
			}
			seen++
		}
	}
	if seen < 4 {
		t.Errorf("read %d Go files of the program and shardplan: the census no longer sees them", seen)
	}
}

// The planted control: a module import, a third-party import and shardplan in shardplan itself are each named.
func TestTheImportCensusNamesAForeignImport(t *testing.T) {
	t.Parallel()
	src := "package x\nimport (\n\t\"fmt\"\n\t\"golang.org/x/tools/go/packages\"\n\t\"github.com/full-chaos/dev-health-ops/internal/cigates/docstools\"\n\t\"" + shardplanPath + "\"\n)\n"
	bad, err := importDefects("x.go", []byte(src), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) != 2 {
		t.Errorf("with shardplan allowed: %v, want the tools and docstools imports", bad)
	}
	if bad, _ := importDefects("x.go", []byte(src), false); len(bad) != 3 {
		t.Errorf("with shardplan not allowed: %v, want three", bad)
	}
}

func runVerb(t *testing.T, stdin string, args ...string) (string, string, int) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(stdin), &stdout, &stderr)
	return stdout.String(), stderr.String(), code
}

func writeFile(t *testing.T, dir, name, text string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Each verb reads its flags and files as the awk script read its variables and files, and prints what its port returns.
func TestEveryVerbPrintsWhatItsPortReturns(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := writeFile(t, dir, "w.tsv", "a\t5\nb\t7\nc\t3\n")
	sp := writeFile(t, dir, "sp.tsv", "a\t2\n")
	ts := writeFile(t, dir, "ts.tsv", "a\tTestX\t3\na\tTestY\t4\n")
	pkgs := "m/a\nm/b\nm/c\n"
	c := shardplan.Config{Mod: "m", Shard: "1", Count: "2", Rserial: "1", Weights: shardplan.Table{Path: w, Text: "a\t5\nb\t7\nc\t3\n"}}
	c.Splits = shardplan.Table{Path: sp, Text: "a\t2\n"}
	c.Tests = shardplan.Table{Path: ts, Text: "a\tTestX\t3\na\tTestY\t4\n"}
	want := shardplan.Plan(c, pkgs)
	out, errs, code := runVerb(t, pkgs, "plan", "-mod", "m", "-shard", "1", "-count", "2", "-rserial", "1", "-weights", w, "-splits", sp, "-tests", ts)
	if out != want.Stdout || errs != want.Stderr || code != want.Code || out == "" {
		t.Errorf("plan: %q %q %d, want %q %q %d", out, errs, code, want.Stdout, want.Stderr, want.Code)
	}
	out, _, code = runVerb(t, "TestX\nTestY\nTestZ\n", "cut", "-cutkey", "a", "-cutparts", "2", "-tests", ts)
	if code != 0 || out != "TestX\t2\nTestY\t1\nTestZ\t2\n" {
		t.Errorf("cut: exit %d, %q", code, out)
	}
	out, _, code = runVerb(t, "TestA\nTestB\nTestC\n", "providersync", "-shard", "2", "-count", "2", "-weights", writeFile(t, dir, "ps.tsv", "TestA\t100\n"))
	if code != 0 || out != "TestB\nTestC\n" {
		t.Errorf("providersync: exit %d, %q", code, out)
	}
	out, _, code = runVerb(t, "m/a\nm/d\n", "missing-rows", "-mod", "m", "-weights", w)
	if code != 0 || out != "d\n" {
		t.Errorf("missing-rows: exit %d, %q", code, out)
	}
	summary := writeFile(t, dir, "summary.md", "before\n")
	stream := writeFile(t, dir, "s.json", `{"Action":"pass","Test":"TestA","Elapsed":31}`+"\n")
	_, errs, code = runVerb(t, "", "unweighted-slow", "-weights", w, "-summary", summary, stream)
	got, err := os.ReadFile(summary)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 || !strings.Contains(errs, "::warning::unweighted-slow-warning: TestA took 31s") || !strings.HasPrefix(string(got), "before\nunweighted-slow warning") {
		t.Errorf("unweighted-slow: exit %d, stderr %q, summary %q", code, errs, got)
	}
}

func TestAWrongCallExitsTwo(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, args := range [][]string{
		{},
		{"shuffle"},
		{"cut", "-cutparts", "2"},
		{"plan", "-shard", "1", "extra"},
		{"plan", "-nosuchflag", "1"},
		{"unweighted-slow", "-weights", "w"},
		{"unweighted-slow", "-weights", "w", filepath.Join(dir, "no-such.json")},
	} {
		if _, errs, code := runVerb(t, "", args...); code != 2 || errs == "" {
			t.Errorf("%q: exit %d, stderr %q; want exit 2 and a message", args, code, errs)
		}
	}
}
