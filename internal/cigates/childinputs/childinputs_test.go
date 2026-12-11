// Package childinputs gates the go test files that start a child process. A child (helm, bash, go, git) can read files
// go test does not list as test inputs, so an edit to them keeps a cached "ok" (CHAOS-11747). A package whose test files
// call exec.Command or exec.CommandContext with a program other than os.Args[0] must call cacheinputs.Track (or TrackRepo, TrackRepoHere: they track every git-tracked file) in a test
// file, or have one exempt.tsv row that names its class (the programs its tests start) and a reason.
//
// Named limits: only direct os/exec calls in *_test.go files are seen (a helper in a non-test file, or another exec
// API, is not), and the check is per package, not per call.
package childinputs_test

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	cacheinputsPath = "github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"
	exemptFile      = "exempt.tsv"
	exemptHeader    = "# Packages whose tests start a child process without cacheinputs.Track (CHAOS-11747): package<TAB>class<TAB>reason.\n" +
		"# class = the programs the tests start, sorted, comma-separated; dynamic = a program name that is not a string literal.\n" +
		"# Regenerate: go test ./internal/cigates/childinputs -run '^TestExemptTableUpdate$' -update (a new row has an empty\n" +
		"# reason, which the gate refuses until a reviewer writes one).\n"
)

var update = flag.Bool("update", false, "rewrite exempt.tsv from the tree")

type execs struct {
	sites    []string
	programs map[string]bool
	tracked  bool
}

func (e *execs) class() string {
	var names []string
	for name := range e.programs {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ",")
}

type row struct{ class, reason string }

func scanFile(pkgs map[string]*execs, pkg, name string, src []byte) error {
	if !bytes.Contains(src, []byte(`"os/exec"`)) && !bytes.Contains(src, []byte(cacheinputsPath)) {
		return nil
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil {
		return err
	}
	var execName, trackName string
	for _, spec := range file.Imports {
		importPath, _ := strconv.Unquote(spec.Path.Value)
		local := path.Base(importPath)
		if spec.Name != nil {
			local = spec.Name.Name
		}
		switch importPath {
		case "os/exec":
			execName = local
		case cacheinputsPath:
			trackName = local
		}
	}
	entry := pkgs[pkg]
	if entry == nil {
		entry = &execs{programs: map[string]bool{}}
	}
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		receiver, ok := selector.X.(*ast.Ident)
		if !ok {
			return true
		}
		switch {
		case trackName != "" && receiver.Name == trackName && (selector.Sel.Name == "Track" || selector.Sel.Name == "TrackRepo" || selector.Sel.Name == "TrackRepoHere"):
			entry.tracked = true
		case execName != "" && receiver.Name == execName && (selector.Sel.Name == "Command" || selector.Sel.Name == "CommandContext"):
			at := 0
			if selector.Sel.Name == "CommandContext" {
				at = 1
			}
			if len(call.Args) <= at || selfExec(call.Args[at]) {
				return true
			}
			entry.sites = append(entry.sites, fmt.Sprintf("%s:%d", name, fset.Position(call.Pos()).Line))
			entry.programs[program(call.Args[at])] = true
		}
		return true
	})
	if len(entry.sites) > 0 || entry.tracked {
		pkgs[pkg] = entry
	}
	return nil
}

func selfExec(arg ast.Expr) bool {
	index, ok := arg.(*ast.IndexExpr)
	if !ok {
		return false
	}
	selector, ok := index.X.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	receiver, ok := selector.X.(*ast.Ident)
	zero, isLit := index.Index.(*ast.BasicLit)
	return ok && receiver.Name == "os" && selector.Sel.Name == "Args" && isLit && zero.Value == "0"
}

func program(arg ast.Expr) string {
	if lit, ok := arg.(*ast.BasicLit); ok && lit.Kind == token.STRING {
		if name, err := strconv.Unquote(lit.Value); err == nil && name != "" {
			return path.Base(name)
		}
	}
	return "dynamic"
}

func scanTree(root string) (map[string]*execs, error) {
	pkgs := map[string]*execs{}
	err := filepath.WalkDir(root, func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if file != root {
				if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" || name == "vendor" || name == "node_modules" {
					return filepath.SkipDir
				}
				if _, err := os.Stat(filepath.Join(file, "go.mod")); err == nil {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if !strings.HasSuffix(file, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, file)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		return scanFile(pkgs, path.Dir(rel), rel, src)
	})
	return pkgs, err
}

func parseExempt(text string) (map[string]row, error) {
	rows := map[string]row{}
	for i, line := range strings.Split(text, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 3 {
			return nil, fmt.Errorf("%s:%d: want package<TAB>class<TAB>reason", exemptFile, i+1)
		}
		if _, seen := rows[fields[0]]; seen {
			return nil, fmt.Errorf("%s:%d: second row for %s", exemptFile, i+1, fields[0])
		}
		rows[fields[0]] = row{class: fields[1], reason: strings.TrimSpace(fields[2])}
	}
	return rows, nil
}

func check(pkgs map[string]*execs, rows map[string]row) []string {
	var findings []string
	for pkg, entry := range pkgs {
		if entry.tracked || len(entry.sites) == 0 {
			continue
		}
		exempt, ok := rows[pkg]
		switch {
		case !ok:
			findings = append(findings, fmt.Sprintf("%s: %s starts %s with no cacheinputs.Track call in the package and no %s row", pkg, entry.sites[0], entry.class(), exemptFile))
		case exempt.class != entry.class():
			findings = append(findings, fmt.Sprintf("%s: the %s row names class %s, the tests start %s", pkg, exemptFile, exempt.class, entry.class()))
		case exempt.reason == "":
			findings = append(findings, fmt.Sprintf("%s: the %s row has no reason", pkg, exemptFile))
		}
	}
	for pkg := range rows {
		if entry := pkgs[pkg]; entry == nil || entry.tracked || len(entry.sites) == 0 {
			findings = append(findings, fmt.Sprintf("%s: stale %s row: the tests start no untracked child process", pkg, exemptFile))
		}
	}
	sort.Strings(findings)
	return findings
}

func realTree(t *testing.T) (map[string]*execs, map[string]row) {
	t.Helper()
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	pkgs, err := scanTree(root)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(exemptFile)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parseExempt(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	return pkgs, rows
}

func TestEveryChildProcessInATestIsTrackedOrExempt(t *testing.T) {
	pkgs, rows := realTree(t)
	for _, finding := range check(pkgs, rows) {
		t.Error(finding)
	}
	if pkgs["deploy/helm/dev-health"] == nil || !pkgs["deploy/helm/dev-health"].tracked {
		t.Error("the scan sees no cacheinputs.Track call in deploy/helm/dev-health: it no longer finds Track calls")
	}
}

func TestExemptTableUpdate(t *testing.T) {
	if !*update {
		t.Skip("-update rewrites exempt.tsv")
	}
	pkgs, rows := realTree(t)
	var lines []string
	for pkg, entry := range pkgs {
		if entry.tracked || len(entry.sites) == 0 {
			continue
		}
		lines = append(lines, pkg+"\t"+entry.class()+"\t"+rows[pkg].reason)
	}
	sort.Strings(lines)
	body := exemptHeader + strings.Join(lines, "\n")
	if len(lines) > 0 {
		body += "\n"
	}
	if err := os.WriteFile(exemptFile, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestThePlantedUntrackedExecFailsTheGate(t *testing.T) {
	t.Parallel()

	files := map[string]string{
		"a/a_test.go":     "package a\nimport \"os/exec\"\nfunc f() { exec.Command(\"bash\", \"x.sh\") }\n",
		"b/b_test.go":     "package b\nimport osexec \"os/exec\"\nfunc f() { osexec.CommandContext(ctx, \"/usr/bin/git\", \"ls-files\") }\n",
		"c/c_test.go":     "package c\nimport (\"os\"; \"os/exec\")\nfunc f() { exec.Command(os.Args[0], \"-test.run=x\") }\n",
		"d/d_test.go":     "package d\nimport \"os/exec\"\nfunc f() { exec.Command(\"helm\", \"template\") }\n",
		"d/track_test.go": "package d\nimport \"" + cacheinputsPath + "\"\nfunc g() { cacheinputs.Track(\".\") }\n",
		"e/e_test.go":     "package e\nimport \"os/exec\"\nfunc f(bin string) { exec.Command(bin) }\n",
		"g/g_test.go":     "package g\nimport \"os/exec\"\nfunc f() { exec.Command(\"go\", \"list\") }\n",
		"h/h_test.go":     "package h\nimport \"os/exec\"\nfunc f() { exec.Command(\"jq\") }\n",
		"i/i_test.go":     "package i\nimport \"strings\"\nfunc f() { strings.Repeat(\"exec.Command(\\\"bash\\\")\", 1) }\n",
	}
	pkgs := map[string]*execs{}
	for name, src := range files {
		if err := scanFile(pkgs, path.Dir(name), name, []byte(src)); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := parseExempt("# header\ne\tdynamic\ttemp tree only\nf\tbash\tgone\ng\tbash\tchanged\nh\tjq\t \n")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"a: a/a_test.go:3 starts bash with no cacheinputs.Track call in the package and no exempt.tsv row",
		"b: b/b_test.go:3 starts git with no cacheinputs.Track call in the package and no exempt.tsv row",
		"f: stale exempt.tsv row: the tests start no untracked child process",
		"g: the exempt.tsv row names class bash, the tests start go",
		"h: the exempt.tsv row has no reason",
	}
	if got := check(pkgs, rows); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("findings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if _, err := parseExempt("a\tbash\tx\na\tbash\ty\n"); err == nil {
		t.Error("a second row for one package parsed")
	}
}
