package run

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The census scope: the non-test .go files of internal/deploy/** and
// internal/deploycli. It pins, by AST token: (1) no read or write of the
// process env (os.Getenv, LookupEnv, Environ, ExpandEnv, Setenv, Unsetenv,
// Clearenv, syscall.Getenv/Environ/Setenv), so no env var opens a fake or
// changes a run; (2) os/exec only in run/run.go and no other process start
// (os.StartProcess, syscall.Exec, ForkExec, StartProcess); (3) no string
// literal whose whole text is a shell name (sh, bash, dash, zsh, ksh, ash,
// busybox, or a path ending in one), and none that holds a shell name followed
// by a -c style flag (-c, -lc, -ec): the literal is split on whitespace and on
// ; & | ( ) { } < > $, backtick, quotes and backslash, so the pair is found after
// ";", "&&", "|", "$(", "(" or quotes; a quoted lone shell name is refused too; (4) no dot import of os, os/exec or
// syscall; (5) every exec.Command / exec.CommandContext call names its binary
// with a string literal (the closed set of run.go); a bare reference to either is a site too. NOT pinned: a shell name with no -c style flag
// right after it in a mixed literal (such as "sh run.sh"); test files;
// reflect/unsafe/linkname/cgo calls; a shell name built from parts at run
// time. A site is reported by file, function and kind; the one row is the
// import of os/exec in run/run.go. The run-time guard is run.Exec: it starts
// no tool off its allow list (git, helm, kubectl), whatever a literal holds.
const execFile = "run/run.go"

var (
	envFuncs   = map[string][]string{"os": {"Getenv", "LookupEnv", "Environ", "ExpandEnv", "Setenv", "Unsetenv", "Clearenv"}, "syscall": {"Getenv", "Environ", "Setenv", "Unsetenv", "Clearenv"}}
	startFuncs = map[string][]string{"os": {"StartProcess"}, "syscall": {"Exec", "ForkExec", "StartProcess"}}
	shellName  = regexp.MustCompile(`^(.*/)?(sh|bash|dash|zsh|ksh|ash|busybox)$`)
	shellFlagC = regexp.MustCompile(`^-[a-z]*c[a-z]*$`)
)

func isShellSep(r rune) bool {
	return unicode.IsSpace(r) || strings.ContainsRune(";&|(){}<>$`\"'\\", r)
}

// shellLiteral reports a literal that holds a shell start: a lone shell token
// (a whole shell name or a quoted one), or a shell token followed by a -c style flag.
func shellLiteral(v string) bool {
	toks := strings.FieldsFunc(v, isShellSep)
	if len(toks) == 1 && shellName.MatchString(toks[0]) {
		return true
	}
	for i := 0; i+1 < len(toks); i++ {
		if shellName.MatchString(toks[i]) && shellFlagC.MatchString(toks[i+1]) {
			return true
		}
	}
	return false
}

var censusRule = astcensus.Rule{
	Dirs:     []string{"internal/deploy", "internal/deploycli"},
	MinFiles: 6,
	Match:    matchCensusSite,
}

var censusRows = map[string]astcensus.Row{
	astcensus.Key("internal/deploy/"+execFile, "<decl>", "import os/exec"): {
		Count: 1, Why: "the exec file of the run package: run.Exec is the one process start, off its allow list git, helm, kubectl",
	},
}

var execNameArg = map[string]int{"Command": 0, "CommandContext": 1}

// literalExecName reports whether the selector on top of stack is the callee of a call whose argument i is a string
// literal. A reference that is no callee names no binary, so it is not a literal.
func literalExecName(stack []ast.Node, i int) bool {
	use := stack[len(stack)-1]
	for p := len(stack) - 2; p >= 0; p-- {
		switch parent := stack[p].(type) {
		case *ast.ParenExpr:
			use = parent
			continue
		case *ast.CallExpr:
			if parent.Fun != use || len(parent.Args) <= i {
				return false
			}
			lit, ok := ast.Unparen(parent.Args[i]).(*ast.BasicLit)
			return ok && lit.Kind == token.STRING
		}
		return false
	}
	return false
}

func matchCensusSite(f *ast.File, stack []ast.Node) []string {
	local := map[string]string{}
	for _, im := range f.Imports {
		path, _ := strconv.Unquote(im.Path.Value)
		name := path[strings.LastIndex(path, "/")+1:]
		if im.Name != nil {
			name = im.Name.Name
		}
		local[name] = path
	}
	var kinds []string
	switch x := stack[len(stack)-1].(type) {
	case *ast.ImportSpec:
		path, _ := strconv.Unquote(x.Path.Value)
		switch path {
		case "os", "os/exec", "syscall":
			if x.Name != nil && x.Name.Name == "." {
				kinds = append(kinds, "dot import "+path)
			}
		}
		if path == "os/exec" {
			kinds = append(kinds, "import os/exec")
		}
	case *ast.SelectorExpr:
		id, ok := ast.Unparen(x.X).(*ast.Ident)
		if !ok {
			return nil
		}
		pkg := local[id.Name]
		if slices.Contains(envFuncs[pkg], x.Sel.Name) {
			kinds = append(kinds, "env access "+pkg+"."+x.Sel.Name)
		}
		if slices.Contains(startFuncs[pkg], x.Sel.Name) {
			kinds = append(kinds, "process start "+pkg+"."+x.Sel.Name)
		}
		if i, ok := execNameArg[x.Sel.Name]; ok && pkg == "os/exec" && !literalExecName(stack, i) {
			kinds = append(kinds, "exec name not a literal")
		}
	case *ast.BasicLit:
		if x.Kind != token.STRING {
			return nil
		}
		v, err := strconv.Unquote(x.Value)
		if err != nil {
			return nil
		}
		if shellLiteral(v) {
			kinds = append(kinds, "shell literal")
		}
	}
	return kinds
}

func TestNoEnvNoShellNoOtherExecSite(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	rule := censusRule
	rule.Skip = func(rel string) bool {
		files = append(files, strings.TrimPrefix(strings.TrimPrefix(rel, "internal/deploy/"), "internal/"))
		return false
	}
	astcensus.Check(t, root, rule, censusRows)
	for _, want := range []string{execFile, "run/state.go", "run/step.go", "inputs/inputs.go", "selfpin/selfpin.go", "deploycli/deploycli.go"} {
		if !slices.Contains(files, want) {
			t.Fatalf("the census did not read %s (read %v)", want, files)
		}
	}
}

// The census catches each planted form and passes a clean file.
func TestTheCensusCatchesEachPlantedForm(t *testing.T) {
	for name, c := range map[string]struct {
		rel, src, fn, kind string
	}{
		"os.Getenv":                      {"inputs/x.go", `package x; import "os"; var _ = os.Getenv("X")`, "<decl>", "env access os.Getenv"},
		"aliased LookupEnv":              {"inputs/x.go", `package x; import o "os"; func f() { o.LookupEnv("X") }`, "f", "env access os.LookupEnv"},
		"os.Environ value":               {"selfpin/x.go", `package x; import "os"; var f = os.Environ`, "<decl>", "env access os.Environ"},
		"syscall.Getenv":                 {"run/x.go", `package x; import "syscall"; func f() { syscall.Getenv("X") }`, "f", "env access syscall.Getenv"},
		"os.Setenv":                      {"run/x.go", `package x; import "os"; func f() { os.Setenv("X", "1") }`, "f", "env access os.Setenv"},
		"exec elsewhere":                 {"inputs/x.go", `package x; import "os/exec"; var _ = exec.Command`, "<decl>", "import os/exec"},
		"os.StartProcess":                {"run/x.go", `package x; import "os"; var _ = os.StartProcess`, "<decl>", "process start os.StartProcess"},
		"syscall.Exec":                   {"run/x.go", `package x; import "syscall"; var _ = syscall.Exec`, "<decl>", "process start syscall.Exec"},
		"aliased ForkExec":               {"run/x.go", `package x; import s "syscall"; var _ = s.ForkExec`, "<decl>", "process start syscall.ForkExec"},
		"sh literal":                     {"run/x.go", `package x; var a = []string{"sh"}`, "<decl>", "shell literal"},
		"bin bash literal":               {"run/x.go", "package x; const b = `/bin/bash`", "<decl>", "shell literal"},
		"sh -c in a string":              {"selfpin/x.go", `package x; const c = "kubectl x; sh  -c y"`, "<decl>", "shell literal"},
		"bash -c in a path":              {"selfpin/x.go", `package x; const c = "/usr/bin/bash -c y"`, "<decl>", "shell literal"},
		"; sh -c":                        {"run/x.go", `package x; const c = "x; sh -c y"`, "<decl>", "shell literal"},
		";sh -c no space":                {"run/x.go", `package x; const c = "x;sh -c y"`, "<decl>", "shell literal"},
		"|bash -c no space":              {"run/x.go", `package x; const c = "x|bash -c y"`, "<decl>", "shell literal"},
		"$(bash -c":                      {"run/x.go", `package x; const c = "echo $(bash -c id)"`, "<decl>", "shell literal"},
		"(sh -c":                         {"run/x.go", `package x; const c = "(sh -c id)"`, "<decl>", "shell literal"},
		"quoted bash quoted -c":          {"run/x.go", "package x; const c = `\"bash\" \"-c\" id`", "<decl>", "shell literal"},
		"&& sh -c":                       {"run/x.go", `package x; const c = "a && sh -c b"`, "<decl>", "shell literal"},
		"| bash -c":                      {"run/x.go", `package x; const c = "a | bash -c b"`, "<decl>", "shell literal"},
		"backtick sh -c":                 {"run/x.go", "package x; const c = \"`sh -c id`\"", "<decl>", "shell literal"},
		"bash -lc":                       {"run/x.go", `package x; const c = "x; bash -lc y"`, "<decl>", "shell literal"},
		"env sh -c":                      {"run/x.go", `package x; const c = "/usr/bin/env sh -c y"`, "<decl>", "shell literal"},
		"newline sh -c":                  {"run/x.go", `package x; const c = "x\nsh -c y"`, "<decl>", "shell literal"},
		"quoted lone bash":               {"run/x.go", `package x; const c = "'bash'"`, "<decl>", "shell literal"},
		"dot import os":                  {"run/x.go", `package x; import . "os"; var _ = Args`, "<decl>", "dot import os"},
		"dot import syscall":             {"run/x.go", `package x; import . "syscall"; var _ = Getpid`, "<decl>", "dot import syscall"},
		"exec.Command(name)":             {execFile, `package x; import "os/exec"; func f(n string) { exec.Command(n) }`, "f", "exec name not a literal"},
		"exec.CommandContext(ctx, name)": {execFile, `package x; import ("context"; "os/exec"); func f(c context.Context, n string) { exec.CommandContext(c, n, "x") }`, "f", "exec name not a literal"},
		"aliased exec, name from argv":   {execFile, `package x; import e "os/exec"; func f(a []string) { e.Command(a[0], a[1:]...) }`, "f", "exec name not a literal"},
	} {
		t.Run(name, func(t *testing.T) {
			problems := plantedProblems(t, c.rel, c.src)
			key := astcensus.Key("internal/deploy/"+c.rel, c.fn, c.kind)
			for _, p := range problems {
				if strings.Contains(p, key+": found") {
					return
				}
			}
			t.Fatalf("want a problem naming %q, got %q", key, problems)
		})
	}
	clean := `package x; import ("context"; "os"; "os/exec"; "syscall"); var _ = os.Args; var _ = exec.Command("git", "x"); var _ = syscall.Umask; var a = []string{"git", "-C", "bash.d", "shell", "kubectl", "-c", "run bash docs", "sh run.sh", "x ; git -c maintenance.auto=false", "echo $(date)"}; func f(c context.Context, a []string) { exec.CommandContext(c, "helm", a...) }`
	if got := plantedProblems(t, execFile, clean); len(got) != 0 {
		t.Fatalf("a clean exec file: %q", got)
	}
}

func plantedProblems(t *testing.T, rel, src string) []string {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, "internal", "deploy", filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "internal", "deploycli"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := censusRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, censusRows)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

func TestTheCensusSeesThroughParentheses(t *testing.T) {
	for _, c := range []struct {
		name, rel, src, fn, kind string
	}{
		{"callee of an exec call", execFile, `package x; import "os/exec"; func f(n string) { (exec.Command)(n) }`, "f", "exec name not a literal"},
		{"receiver of an exec call", execFile, `package x; import "os/exec"; func f(n string) { (exec).Command(n) }`, "f", "exec name not a literal"},
		{"callee and receiver of an exec call", execFile, `package x; import "os/exec"; func f(n string) { ((exec).Command)(n) }`, "f", "exec name not a literal"},
		{"base of an env read", "inputs/x.go", `package x; import "os"; func f() { (os).Getenv("X") }`, "f", "env access os.Getenv"},
		{"base of a process start", "run/x.go", `package x; import "syscall"; var _ = (syscall).ForkExec`, "<decl>", "process start syscall.ForkExec"},
		{"callee of an env read control", "inputs/x.go", `package x; import "os"; func f() { (os.Getenv)("X") }`, "f", "env access os.Getenv"},
		{"plain exec name control", execFile, `package x; import "os/exec"; func f(n string) { exec.Command(n) }`, "f", "exec name not a literal"},
	} {
		t.Run(c.name, func(t *testing.T) {
			problems := plantedProblems(t, c.rel, c.src)
			key := astcensus.Key("internal/deploy/"+c.rel, c.fn, c.kind)
			for _, p := range problems {
				if strings.Contains(p, key+": found") {
					return
				}
			}
			t.Fatalf("want a problem naming %q, got %q", key, problems)
		})
	}
}

// A parenthesized literal is a literal: exec.Command(("ls")) is no false hit.
func TestTheCensusTakesAParenthesizedExecNameAsALiteral(t *testing.T) {
	for _, c := range []struct{ name, src string }{
		{"parenthesized name", `package x; import "os/exec"; func f() { exec.Command(("ls")) }`},
		{"parenthesized name of a context call", `package x; import ("context"; "os/exec"); func f(c context.Context) { exec.CommandContext(c, (("ls"))) }`},
		{"parenthesized callee and name", `package x; import "os/exec"; func f() { (exec.Command)(("ls")) }`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := plantedProblems(t, execFile, c.src); len(got) != 0 {
				t.Fatalf("problems = %q, want none", got)
			}
		})
	}
}

func TestTheCensusCountsAnExecCommandHeldAsAValue(t *testing.T) {
	const kind = "exec name not a literal"
	for _, c := range []struct {
		name, src string
		found     int
	}{
		{"method value", `package x; import "os/exec"; func f() { c := exec.Command; c("ls") }`, 1},
		{"passed value", `package x; import "os/exec"; func f() { use(exec.Command) }`, 1},
		{"passed context value", `package x; import "os/exec"; func f() { use(exec.CommandContext) }`, 1},
		{"aliased method value", `package x; import e "os/exec"; func f() { c := e.Command; c("ls") }`, 1},
		{"parenthesized value", `package x; import "os/exec"; func f() { c := (exec.Command); c("ls") }`, 1},
		{"call with a variable name and a value", `package x; import "os/exec"; func f(n string) { exec.Command(n); use(exec.Command) }`, 2},
		{"call with a literal name and a value", `package x; import "os/exec"; func f() { exec.Command("ls"); use(exec.Command) }`, 1},
		{"literal call control", `package x; import "os/exec"; func f() { exec.Command("ls") }`, 0},
		{"other member control", `package x; import "os/exec"; func f() { use(exec.ErrNotFound); use(exec.LookPath) }`, 0},
		{"other package control", `package x; import "os/exec"; func f(o other) { use(o.Command) }`, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			problems := plantedProblems(t, execFile, c.src)
			if c.found == 0 {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			want := astcensus.Key("internal/deploy/"+execFile, "f", kind) + ": found " + strconv.Itoa(c.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
