package clicredentials

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// The raw open-failure cause (Config.RawCause) carries the login and password
// the driver settled on. Every place that calls a store opener built with it
// must print through the driver-resolved credentials (driverCredentials), either
// in its own function or, where the opener's error is only returned, in the
// function that prints it (runTarget joins it for any error the executor returns).
// A new caller of those openers fails here until it is classified.
var rawCauseOpenerCallers = map[string]string{
	"internal/synccli/inline.go:InlineExecutor":        "InlineExecutor",
	"internal/synccli/local.go:runLocalRepo":           "runTarget",
	"internal/synccli/synccli.go:runTeams":             "runTeams",
	"internal/synccli/teamscatalog.go:runCatalogTeams": "runCatalogTeams",
}

func TestEveryCallerOfARawCauseOpenerJoinsTheDriverCredentials(t *testing.T) {
	directory := filepath.Join("..", "synccli")
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	callers := map[string]bool{}
	joins := map[string]bool{}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(directory, name), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range parsed.Decls {
			function, ok := decl.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch fun := call.Fun.(type) {
				case *ast.SelectorExpr:
					if fun.Sel.Name == "openStore" || fun.Sel.Name == "OpenStore" {
						callers["internal/synccli/"+name+":"+function.Name.Name] = true
					}
				case *ast.Ident:
					if fun.Name == "driverCredentials" {
						joins[function.Name.Name+"@"+name] = true
					}
				}
				return true
			})
		}
	}

	var found []string
	for key := range callers {
		found = append(found, key)
	}
	sort.Strings(found)
	var want []string
	for key := range rawCauseOpenerCallers {
		want = append(want, key)
	}
	sort.Strings(want)
	if !reflect.DeepEqual(found, want) {
		t.Fatalf("callers of the store openers are %v, classified %v: classify the new caller and prove its print joins driverCredentials", found, want)
	}
	for key, printer := range rawCauseOpenerCallers {
		file := key[strings.LastIndex(key[:strings.Index(key, ":")], "/")+1 : strings.Index(key, ":")]
		printerFile := file
		if printer == "runTarget" {
			printerFile = "target.go"
		}
		if !joins[printer+"@"+printerFile] {
			t.Errorf("%s opens the store with the raw cause, and %s (%s) does not join driverCredentials(err) into what it prints", key, printer, printerFile)
		}
	}
}
