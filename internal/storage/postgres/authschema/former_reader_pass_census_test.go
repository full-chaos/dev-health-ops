package authschema

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

// The former workload reader read and revoke belong to the Apply pass (auth-migrate, the reader lists' union) only:
// the auth-grants Job runs Grants without the reader lists, where every session reader would look like a former one.
// The census pins that by source: Options.formerReaderPass is set in exactly one place, func apply, and every call into
// the former-reader code sits in applyRuntimeGrants under "if options.formerReaderPass".

var formerReaderFuncs = []string{"formerWorkloadReaders", "routineAndTypeGrants", "formerReaderRevokes", "formerReaderNarrowing"}

func TestFormerReaderCodeRunsOnlyInTheApplyPass(t *testing.T) {
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	files := map[string]*ast.File{}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files[path] = file
	}
	if len(files) == 0 {
		t.Fatal("no package sources found")
	}
	for _, finding := range formerReaderPassFindings(files) {
		t.Error(finding)
	}
}

// TestFormerReaderCensusCatchesAGrantsPassCall runs the census over planted source, so a census that stopped matching
// cannot pass unnoticed.
func TestFormerReaderCensusCatchesAGrantsPassCall(t *testing.T) {
	const planted = `package p
func apply(options Options) { options.formerReaderPass = true }
func grants(options Options) { options.formerReaderPass = true }
func applyRuntimeGrants(options Options) {
	if options.formerReaderPass {
		formerWorkloadReaders()
		routineAndTypeGrants()
		formerReaderRevokes()
		formerReaderNarrowing()
	}
	formerReaderNarrowing()
}
func applyGrantsAndVerify() { formerWorkloadReaders() }
`
	file, err := parser.ParseFile(token.NewFileSet(), "planted.go", planted, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := formerReaderPassFindings(map[string]*ast.File{"apply.go": file})
	want := []string{
		"apply.go: formerReaderNarrowing called outside \"if options.formerReaderPass\" in applyRuntimeGrants",
		"apply.go: formerReaderPass is set in apply.go/apply, apply.go/grants; want only apply.go/apply",
		"apply.go: formerWorkloadReaders called in applyGrantsAndVerify; want only applyRuntimeGrants",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("findings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	clean := `package p
func apply(options Options) { options.formerReaderPass = true }
func applyRuntimeGrants(options Options) {
	if options.formerReaderPass {
		formerWorkloadReaders()
		routineAndTypeGrants()
		formerReaderRevokes()
		formerReaderNarrowing()
	}
}
`
	file, err = parser.ParseFile(token.NewFileSet(), "clean.go", clean, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := formerReaderPassFindings(map[string]*ast.File{"apply.go": file}); len(got) != 0 {
		t.Fatalf("findings on clean source: %v", got)
	}
}

// TestFormerReaderCensusCatchesAnAliasedHelper plants a helper taken as a value in Grants and called through the alias,
// so a census that sees only direct calls fails here.
func TestFormerReaderCensusCatchesAnAliasedHelper(t *testing.T) {
	got := plantedFormerReaderFindings(t, `package p
func apply(options Options) { options.formerReaderPass = true }
func Grants(ctx context.Context, tx Tx, options Options) {
	readFormer := formerWorkloadReaders
	_, _ = readFormer(ctx, tx, options)
}
func applyRuntimeGrants(options Options) {
	if options.formerReaderPass {
		formerWorkloadReaders()
		routineAndTypeGrants()
		formerReaderRevokes()
		formerReaderNarrowing()
	}
}
`)
	want := []string{
		"apply.go: formerWorkloadReaders referenced in Grants, not called; want only a direct call in applyRuntimeGrants under \"if options.formerReaderPass\"",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("findings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestFormerReaderCensusCatchesAFileScopeSetter plants a package var whose func sets formerReaderPass, so a census that
// reads only func bodies fails here.
func TestFormerReaderCensusCatchesAFileScopeSetter(t *testing.T) {
	got := plantedFormerReaderFindings(t, `package p
func apply(options Options) { options.formerReaderPass = true }
var setPass = func(o *Options) { o.formerReaderPass = true }
func Grants(options Options) { setPass(&options) }
func applyRuntimeGrants(options Options) {
	if options.formerReaderPass {
		formerWorkloadReaders()
		routineAndTypeGrants()
		formerReaderRevokes()
		formerReaderNarrowing()
	}
}
`)
	want := []string{
		"apply.go: formerReaderPass is set in apply.go/apply, apply.go/var setPass; want only apply.go/apply",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("findings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestFormerReaderCensusCatchesAnUnguardedRoutineAndTypeGrants plants a routineAndTypeGrants call before the guard in
// applyRuntimeGrants, so a census that does not list routineAndTypeGrants fails here.
func TestFormerReaderCensusCatchesAnUnguardedRoutineAndTypeGrants(t *testing.T) {
	got := plantedFormerReaderFindings(t, `package p
func apply(options Options) { options.formerReaderPass = true }
func applyRuntimeGrants(ctx context.Context, tx Tx, options Options, schemaID ValidatedIdentifier) {
	_, _ = routineAndTypeGrants(ctx, tx, options, schemaID, "go_api")
	if options.formerReaderPass {
		formerWorkloadReaders()
		routineAndTypeGrants()
		formerReaderRevokes()
		formerReaderNarrowing()
	}
}
`)
	want := []string{
		"apply.go: routineAndTypeGrants called outside \"if options.formerReaderPass\" in applyRuntimeGrants",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("findings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestFormerReaderCensusStopsAtAFuncLitAndAMethod plants a helper call in a func literal inside the guard and a guarded
// call in a method named applyRuntimeGrants, so a census that keys on the enclosing function name fails here.
func TestFormerReaderCensusStopsAtAFuncLitAndAMethod(t *testing.T) {
	const guarded = `
func applyRuntimeGrants(options Options) {
	if options.formerReaderPass {
		formerWorkloadReaders()
		routineAndTypeGrants()
		formerReaderRevokes()
		formerReaderNarrowing()
	}
}
`
	for _, c := range []struct {
		name string
		src  string
		want []string
	}{
		{"defer func literal in the guard", `package p
func apply(options Options) { options.formerReaderPass = true }
func applyRuntimeGrants(ctx context.Context, conn Conn, options Options, schemaID ValidatedIdentifier) {
	if options.formerReaderPass {
		defer func() {
			_, _ = routineAndTypeGrants(ctx, conn, options, schemaID, options.RuntimeRole)
		}()
		formerWorkloadReaders()
		routineAndTypeGrants()
		formerReaderRevokes()
		formerReaderNarrowing()
	}
}
`, []string{
			"apply.go: routineAndTypeGrants called in a func literal in applyRuntimeGrants; want only a direct call in applyRuntimeGrants under \"if options.formerReaderPass\"",
		}},
		{"method named applyRuntimeGrants", `package p
func apply(options Options) { options.formerReaderPass = true }
func (options Options) applyRuntimeGrants(ctx context.Context, q Querier) {
	if options.formerReaderPass {
		_, _ = formerWorkloadReaders(ctx, q, options)
	}
}
` + guarded, []string{
			"apply.go: formerWorkloadReaders called in method applyRuntimeGrants; want only applyRuntimeGrants",
		}},
	} {
		if got := plantedFormerReaderFindings(t, c.src); !slices.Equal(got, c.want) {
			t.Errorf("%s: findings:\n%s\nwant:\n%s", c.name, strings.Join(got, "\n"), strings.Join(c.want, "\n"))
		}
	}
}

// plantedFormerReaderFindings runs the census over planted source keyed as apply.go.
func plantedFormerReaderFindings(t *testing.T, src string) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "planted.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	return formerReaderPassFindings(map[string]*ast.File{"apply.go": file})
}

// formerReaderPassFindings names every place where the former-reader code could run outside the Apply pass. It reads
// func bodies and package var and const values, by syntax only: a former-reader helper named anywhere but as the callee
// of a direct call is a finding, so an alias or a func value cannot hide a call.
func formerReaderPassFindings(files map[string]*ast.File) []string {
	var findings, setters []string
	called := map[string]bool{}
	walk := func(name, where string, root ast.Node) {
		var stack []ast.Node
		ast.Inspect(root, func(n ast.Node) bool {
			if n == nil {
				stack = stack[:len(stack)-1]
				return true
			}
			stack = append(stack, n)
			switch node := n.(type) {
			case *ast.AssignStmt:
				for _, lhs := range node.Lhs {
					if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "formerReaderPass" {
						setters = append(setters, name+"/"+where)
					}
				}
			case *ast.KeyValueExpr:
				if key, ok := node.Key.(*ast.Ident); ok && key.Name == "formerReaderPass" {
					setters = append(setters, name+"/"+where)
				}
			case *ast.Ident:
				if !slices.Contains(formerReaderFuncs, node.Name) {
					return true
				}
				if len(stack) >= 2 {
					if call, ok := stack[len(stack)-2].(*ast.CallExpr); ok && call.Fun == node {
						return true
					}
				}
				findings = append(findings, name+": "+node.Name+" referenced in "+where+", not called; want only a direct call in applyRuntimeGrants under \"if options.formerReaderPass\"")
			case *ast.CallExpr:
				ident, ok := node.Fun.(*ast.Ident)
				if !ok || !slices.Contains(formerReaderFuncs, ident.Name) {
					return true
				}
				called[ident.Name] = true
				if where == "applyRuntimeGrants" && inFuncLit(stack) {
					findings = append(findings, name+": "+ident.Name+" called in a func literal in "+where+"; want only a direct call in applyRuntimeGrants under \"if options.formerReaderPass\"")
					return true
				}
				if where != "applyRuntimeGrants" {
					findings = append(findings, name+": "+ident.Name+" called in "+where+"; want only applyRuntimeGrants")
					return true
				}
				if !underFormerReaderPass(stack) {
					findings = append(findings, name+": "+ident.Name+" called outside \"if options.formerReaderPass\" in applyRuntimeGrants")
				}
			}
			return true
		})
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		for _, decl := range files[name].Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				// A method is never the package-level applyRuntimeGrants or apply, whatever its name.
				where := decl.Name.Name
				if decl.Recv != nil {
					where = "method " + where
				}
				if decl.Body != nil {
					walk(name, where, decl.Body)
				}
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					value, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, v := range value.Values {
						walk(name, decl.Tok.String()+" "+value.Names[0].Name, v)
					}
				}
			}
		}
	}
	if len(setters) != 1 || setters[0] != "apply.go/apply" {
		where := strings.Join(setters, ", ")
		if where == "" {
			where = "no function"
		}
		findings = append(findings, "apply.go: formerReaderPass is set in "+where+"; want only apply.go/apply")
	}
	for _, name := range formerReaderFuncs {
		if !called[name] {
			findings = append(findings, "census: no call of "+name+" found; a rename leaves the census blind")
		}
	}
	sort.Strings(findings)
	return findings
}

// inFuncLit reports whether a func literal is on stack: a call in it runs when the literal runs, not in the guard.
func inFuncLit(stack []ast.Node) bool {
	for _, n := range stack {
		if _, ok := n.(*ast.FuncLit); ok {
			return true
		}
	}
	return false
}

// underFormerReaderPass reports whether a node on stack is the body of "if options.formerReaderPass".
func underFormerReaderPass(stack []ast.Node) bool {
	for i, n := range stack {
		ifStmt, ok := n.(*ast.IfStmt)
		if !ok || i+1 >= len(stack) || stack[i+1] != ifStmt.Body {
			continue
		}
		sel, ok := ifStmt.Cond.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "formerReaderPass" {
			continue
		}
		if x, ok := sel.X.(*ast.Ident); ok && x.Name == "options" {
			return true
		}
	}
	return false
}
