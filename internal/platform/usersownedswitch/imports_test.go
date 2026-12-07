package usersownedswitch

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// allowedImports is the exact import list of the leaf: the standard library it needs, log/slog, and the OpenTelemetry
// metric API (otel, otel/metric and otel/attribute). No internal/* package: the leaf sits under every binary.
var allowedImports = []string{
	"context",
	"go.opentelemetry.io/otel",
	"go.opentelemetry.io/otel/attribute",
	"go.opentelemetry.io/otel/metric",
	"log/slog",
	"strings",
}

func TestUsersOwnedSwitchImportsOnlyTheAllowedPackages(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			seen[path] = true
		}
	}
	var got []string
	for path := range seen {
		got = append(got, path)
	}
	sort.Strings(got)
	if strings.Join(got, ",") != strings.Join(allowedImports, ",") {
		t.Errorf("the leaf imports %v, want exactly %v", got, allowedImports)
	}
}
