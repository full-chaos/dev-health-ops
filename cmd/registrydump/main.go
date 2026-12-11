// Command registrydump enumerates query-api's registered GraphQL
// documents by static reflection over the actual source of the
// internal/queryapi/server package -- never a hand-maintained list.
//
// Why source-level reflection rather than importing the package: the
// registration tables are unexported vars of a package that links the
// whole query-api, and the go-api-tools image builds this tool from a
// minimal tree. This tool parses every non-test .go file of the package
// with go/parser/go/ast -- the same source the running binary compiles
// from -- and extracts two things structurally, never by name-matching a
// copy pasted elsewhere:
//
//  1. every top-level `const registered*Document = ...` declaration's
//     literal text, and
//  2. the registration tables: the `[]documentRegistration{...}` vars
//     listed in documentRegistrationTables. Each row names an operation,
//     the const of its current text and, in order, the consts of the
//     texts it accepted before (CHAOS-8000 dual accept). query-api builds
//     its digest maps from the same tables (buildDocumentRegistry).
//
// A document added to production tomorrow needs no change here: it shows
// up as a new const and a new row, and this tool discovers both on its
// next run because it re-parses the real package every invocation.
// Anything it cannot account for -- a const no row names, a row naming no
// const, a table missing from documentRegistrationTables, a write to a
// table or to the built maps after their declaration, a digest shared by
// two texts -- is a finding, not a tool bug: this prints it to stderr and
// exits non-zero rather than silently emitting a partial list.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	schemav1 "github.com/full-chaos/dev-health-ops/contracts/graphql/v1"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
)

// registeredDocument is one row of the enumeration this tool emits: the
// operation name a real request resolves to (a registration row's
// Operation) paired with the exact registered document text (the const the
// row names) and that text's digest.
//
// Digest is computed by calling internal/digest.Document -- the SAME
// function query_route.go's digestHex wraps -- rather than a second,
// hand-typed sha256(TrimSpace(...)) here. CHAOS-4696's whole point is
// that a comparison is only proof when both sides are independently
// sourced; reimplementing the digest algorithm a second time in this
// tool would reintroduce exactly the kind of two-copies drift risk this
// refactor closes for the OTHER half (document text vs const identity).
// The digest algorithm itself is trivial and shared by import, not by
// convention -- only the wire-form comparison in
// scripts/graphql-wire-parity.ts is the genuinely independent side.
type registeredDocument struct {
	Operation string `json:"operation"`
	Document  string `json:"document"`
	ConstName string `json:"const_name"`
	Digest    string `json:"digest"`
	// Kind is the document's operation type, read by digest.DocumentKind
	// from the registered text itself: "query" or "mutation".
	Kind string `json:"kind"`
	// Legacy is true for a text the operation accepted BEFORE its current one (CHAOS-8000 dual
	// accept): its row names it in Legacy, not in Current, and the operation keeps ONE current
	// document. Absent (false) for the current text.
	Legacy bool `json:"legacy,omitempty"`
}

var documentConstPattern = regexp.MustCompile(`^registered.*Document$`)

const (
	registrationType      = "documentRegistration"
	registrationTablesVar = "documentRegistrationTables"
)

// builtMaps are the maps query-api builds from the tables; digestByOperation is newQueryHandlerWithEdge's copy of
// the current one. A write to any of them would serve a document no table row lists.
var builtMaps = map[string]bool{
	"digestByOperation":           true,
	"registeredDigestByOperation": true,
	"legacyDigestsByOperation":    true,
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("registrydump", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dirPath := flags.String("dir", "", "the internal/queryapi/server package directory: every non-test .go file in it is read (required unless -file or -schema-digest)")
	filePath := flags.String("file", "", "a .go file of that package, for example internal/queryapi/server/query_route.go: every non-test .go file in its directory is read, as with -dir")
	schemaDigest := flags.Bool("schema-digest", false, "print the canonical schema-digest value and exit (does not need -dir or -file)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	// CHAOS-4696 PR2: -schema-digest is the ONE producer of the schema
	// digest used to key proof receipts (go_api_proof_run/go_api_candidate_build)
	// -- ops CI, harnesses, and anyone recording those rows should all run
	// THIS, never hand-type or copy a value from somewhere else. It calls
	// the exact same digest.Schema(schemav1.SDL) a running query-api
	// process computes internally for its own schema digest
	// (query_route_build.go's buildQueryRoute; CHAOS-5013 removed the
	// operator-supplied GO_API_SCHEMA_DIGEST env var and the startup
	// verification against it -- the process no longer takes this value
	// from anywhere, it always computes it), so a value this prints can
	// never disagree with what a query-api binary built from the same
	// checkout actually uses.
	if *schemaDigest {
		fmt.Fprintln(stdout, digest.Schema(schemav1.SDL))
		return 0
	}

	dir, err := packageDir(*dirPath, *filePath)
	if err != nil {
		fmt.Fprintf(stderr, "registrydump: %v\n", err)
		return 2
	}

	docs, err := enumerate(dir)
	if err != nil {
		fmt.Fprintf(stderr, "registrydump: %v\n", err)
		return 1
	}

	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(docs); err != nil {
		fmt.Fprintf(stderr, "registrydump: encode: %v\n", err)
		return 1
	}
	return 0
}

// packageDir resolves -dir or -file to the package directory. -file names one non-test .go file of the package and
// means its directory: older callers (the web repo's graphql-wire-parity script) pass
// `-file internal/queryapi/server/query_route.go`.
func packageDir(dir, file string) (string, error) {
	switch {
	case dir != "" && file != "":
		return "", errors.New("pass -dir or -file, not both")
	case dir != "":
		info, err := os.Stat(dir)
		if err != nil {
			return "", fmt.Errorf("-dir: %w", err)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("-dir %s is not a directory", dir)
		}
		return dir, nil
	case file == "":
		return "", errors.New("-dir (or -file) is required (or pass -schema-digest)")
	case !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go"):
		return "", fmt.Errorf("-file %s is not a non-test .go file", file)
	}
	info, err := os.Stat(file)
	if err != nil {
		return "", fmt.Errorf("-file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("-file %s is not a regular file", file)
	}
	return filepath.Dir(file), nil
}

// registrationRow is one row of a registration table: the operation and the const names of its current and legacy
// texts, in row order.
type registrationRow struct {
	operation string
	current   string
	legacy    []string
	at        string
}

func enumerate(dir string) ([]registeredDocument, error) {
	fset, files, err := parsePackage(dir)
	if err != nil {
		return nil, err
	}
	documentByConstName, err := documentConsts(fset, files)
	if err != nil {
		return nil, err
	}
	tables, rows, err := registrationTables(fset, files, dir)
	if err != nil {
		return nil, err
	}
	if err := refuseLateWrites(fset, files, tables); err != nil {
		return nil, err
	}

	// Cross-check: every registered*Document const must be named by exactly one row, and every name must resolve. A
	// mismatch here is exactly the class of gap CHAOS-4466/CHAOS-4495 produced with a hand-maintained list --
	// surfaced loudly instead of silently under-enumerating.
	var docs []registeredDocument
	namedBy := map[string]string{}
	seenDigest := map[string]string{}
	add := func(row registrationRow, constName string, legacy bool) error {
		if other, named := namedBy[constName]; named {
			return fmt.Errorf("%s: %q names const %s, which %q already names: a const may be named once", row.at, row.operation, constName, other)
		}
		text, ok := documentByConstName[constName]
		if !ok {
			return fmt.Errorf("%s: %q names const %s, which was not found among registered*Document consts", row.at, row.operation, constName)
		}
		namedBy[constName] = row.operation
		kind, err := digest.DocumentKind(text)
		if err != nil {
			return fmt.Errorf("%s: %q (const %s): %w", row.at, row.operation, constName, err)
		}
		d := digest.Document(text)
		if other, dup := seenDigest[d]; dup {
			return fmt.Errorf("%s: %q (const %s) has digest %s, already registered for %q: a digest may map to one operation only", row.at, row.operation, constName, d, other)
		}
		seenDigest[d] = row.operation
		docs = append(docs, registeredDocument{Operation: row.operation, Document: text, ConstName: constName, Digest: d, Kind: kind, Legacy: legacy})
		return nil
	}
	for _, row := range rows {
		if err := add(row, row.current, false); err != nil {
			return nil, err
		}
		for _, constName := range row.legacy {
			if err := add(row, constName, true); err != nil {
				return nil, err
			}
		}
	}
	var orphaned []string
	for name := range documentByConstName {
		if _, named := namedBy[name]; !named {
			orphaned = append(orphaned, name)
		}
	}
	if len(orphaned) != 0 {
		sort.Strings(orphaned)
		return nil, fmt.Errorf("registered*Document consts no registration row names (unreachable by any request, or the table read above missed them): %v", orphaned)
	}

	// Operation order; within an operation the current text first, then the legacy ones in row order.
	sort.SliceStable(docs, func(i, j int) bool {
		if docs[i].Operation != docs[j].Operation {
			return docs[i].Operation < docs[j].Operation
		}
		return !docs[i].Legacy && docs[j].Legacy
	})
	return docs, nil
}

// parsePackage parses every non-test .go file of dir (the files go build would read, build tags aside) with one
// FileSet, in name order, and refuses a directory with none or with two package names.
func parsePackage(dir string) (*token.FileSet, []*ast.File, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("read %s: %w", dir, err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
			continue
		}
		path := filepath.Join(dir, name)
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return nil, nil, fmt.Errorf("parse %s: %w", path, err)
		}
		if len(files) > 0 && file.Name.Name != files[0].Name.Name {
			return nil, nil, fmt.Errorf("%s is package %s but %s is package %s: -dir must name one package", path, file.Name.Name, fset.Position(files[0].Package).Filename, files[0].Name.Name)
		}
		files = append(files, file)
	}
	if len(files) == 0 {
		return nil, nil, fmt.Errorf("%s has no non-test .go file", dir)
	}
	return fset, files, nil
}

// documentConsts reads every top-level `const registered*Document = "..."` of the package: const name -> text.
func documentConsts(fset *token.FileSet, files []*ast.File) (map[string]string, error) {
	documentByConstName := map[string]string{}
	declaredAt := map[string]string{}
	for _, file := range files {
		for _, decl := range file.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.CONST {
				continue
			}
			for _, spec := range genDecl.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				// A single `const NAME = "..."` line is the overwhelmingly
				// common case in this file today (len(Names) == len(Values)
				// == 1), but Go also allows a GROUPED declaration on one
				// line, `const A, B = "x", "y"` -- codex review (2026-08-30)
				// caught that an earlier version of this loop required
				// exactly one name/value pair and silently `continue`d past
				// anything else, so a registered*Document const written in
				// grouped form vanished from documentByConstName with NO
				// error, only becoming visible if digestByOperation also
				// referenced it (the cross-check below would then report it
				// as "not found among registered*Document consts" -- correct
				// but confusing) or, if digestByOperation did NOT reference
				// it either, not becoming visible AT ALL: exactly the class
				// of silent under-enumeration this whole tool exists to
				// prevent, one syntax form lower than the document list
				// itself. Iterating Names/Values pairwise (Go requires equal
				// lengths whenever both are present) closes that gap outright
				// rather than converting it into a different loud failure.
				if len(valueSpec.Names) != len(valueSpec.Values) {
					// Other files of the package hold iota blocks (a name with no value); only a document const must
					// have its own literal.
					documentConst := false
					for _, nameIdent := range valueSpec.Names {
						documentConst = documentConst || documentConstPattern.MatchString(nameIdent.Name)
					}
					if !documentConst {
						continue
					}
					return nil, fmt.Errorf("const declaration has %d name(s) but %d value(s) -- this tool only understands `const NAME = \"...\"` or `const A, B = \"...\", \"...\"` with matching counts", len(valueSpec.Names), len(valueSpec.Values))
				}
				for i, nameIdent := range valueSpec.Names {
					name := nameIdent.Name
					if !documentConstPattern.MatchString(name) {
						continue
					}
					at := fset.Position(nameIdent.Pos()).String()
					if first, dup := declaredAt[name]; dup {
						return nil, fmt.Errorf("const %s is declared twice: %s and %s", name, first, at)
					}
					declaredAt[name] = at
					lit, ok := valueSpec.Values[i].(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						return nil, fmt.Errorf("const %s is not a string literal (got %T) -- registered document consts must stay literal text so this tool can read the exact bytes a real request digests", name, valueSpec.Values[i])
					}
					text, err := strconv.Unquote(lit.Value)
					if err != nil {
						return nil, fmt.Errorf("const %s: unquote: %w", name, err)
					}
					documentByConstName[name] = text
				}
			}
		}
	}
	return documentByConstName, nil
}

type packageVar struct {
	typ   ast.Expr
	value ast.Expr
	at    string
}

// isSliceOf reports whether e is a slice type whose element elem accepts.
func isSliceOf(e ast.Expr, elem func(ast.Expr) bool) bool {
	array, ok := e.(*ast.ArrayType)
	return ok && array.Len == nil && elem(array.Elt)
}

func isRegistrationType(e ast.Expr) bool {
	ident, ok := e.(*ast.Ident)
	return ok && ident.Name == registrationType
}

func isStringType(e ast.Expr) bool {
	ident, ok := e.(*ast.Ident)
	return ok && ident.Name == "string"
}

func isTableType(e ast.Expr) bool {
	return isSliceOf(e, isRegistrationType)
}

func isAggregateType(e ast.Expr) bool {
	return isSliceOf(e, isTableType)
}

// typeOf is a package var's declared type, or else the type of its composite literal value.
func (v packageVar) typeOf() ast.Expr {
	if v.typ != nil {
		return v.typ
	}
	if literal, ok := v.value.(*ast.CompositeLit); ok {
		return literal.Type
	}
	return nil
}

// registrationTables reads documentRegistrationTables and the tables it lists, and returns the table names and the
// rows in table order. It refuses no aggregate or two, a table the aggregate does not list, a table or aggregate that
// is not a composite literal, an unkeyed row, an unknown field, a non-identifier text, a Legacy list that is present
// but empty, and an operation registered twice.
func registrationTables(fset *token.FileSet, files []*ast.File, dir string) (map[string]bool, []registrationRow, error) {
	vars := map[string]packageVar{}
	var varNames []string
	for _, file := range files {
		for _, decl := range file.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.VAR {
				continue
			}
			for _, spec := range genDecl.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, name := range valueSpec.Names {
					v := packageVar{typ: valueSpec.Type, at: fset.Position(name.Pos()).String()}
					if len(valueSpec.Values) == len(valueSpec.Names) {
						v.value = valueSpec.Values[i]
					}
					vars[name.Name] = v
					varNames = append(varNames, name.Name)
				}
			}
		}
	}

	var aggregates []string
	tables := map[string]bool{}
	for _, name := range varNames {
		typ := vars[name].typeOf()
		switch {
		case name == registrationTablesVar || isAggregateType(typ):
			aggregates = append(aggregates, name)
		case isTableType(typ):
			tables[name] = true
		}
	}
	if len(aggregates) == 0 {
		return nil, nil, fmt.Errorf("found no %s var in %s -- the tables may have been renamed or restructured; this tool needs updating, not the caller silently getting zero documents", registrationTablesVar, dir)
	}
	if len(aggregates) > 1 || aggregates[0] != registrationTablesVar {
		return nil, nil, fmt.Errorf("found %v: exactly one [][]documentRegistration var, named %s, may list the registration tables", aggregates, registrationTablesVar)
	}
	aggregate := vars[registrationTablesVar]
	aggregateLiteral, ok := aggregate.value.(*ast.CompositeLit)
	if !ok || !isAggregateType(aggregateLiteral.Type) {
		return nil, nil, fmt.Errorf("%s: %s is not a [][]documentRegistration composite literal (got %T)", aggregate.at, registrationTablesVar, aggregate.value)
	}

	listed := map[string]bool{}
	var rows []registrationRow
	rowAt := map[string]string{}
	for _, element := range aggregateLiteral.Elts {
		ident, ok := element.(*ast.Ident)
		if !ok {
			return nil, nil, fmt.Errorf("%s: %s lists a %T, not a bare table name", fset.Position(element.Pos()), registrationTablesVar, element)
		}
		if listed[ident.Name] {
			return nil, nil, fmt.Errorf("%s: %s lists table %s twice", fset.Position(ident.Pos()), registrationTablesVar, ident.Name)
		}
		listed[ident.Name] = true
		table, declared := vars[ident.Name]
		if !declared {
			return nil, nil, fmt.Errorf("%s: %s lists %s, which is no package var", fset.Position(ident.Pos()), registrationTablesVar, ident.Name)
		}
		literal, ok := table.value.(*ast.CompositeLit)
		if !ok || !isTableType(literal.Type) {
			return nil, nil, fmt.Errorf("%s: table %s is not a []documentRegistration composite literal (got %T)", table.at, ident.Name, table.value)
		}
		tables[ident.Name] = true
		for _, rowExpr := range literal.Elts {
			row, err := registrationRowOf(fset, ident.Name, rowExpr)
			if err != nil {
				return nil, nil, err
			}
			if first, dup := rowAt[row.operation]; dup {
				return nil, nil, fmt.Errorf("operation %q is registered twice: %s and %s", row.operation, first, row.at)
			}
			rowAt[row.operation] = row.at
			rows = append(rows, row)
		}
	}
	var orphans []string
	for name := range tables {
		if !listed[name] {
			orphans = append(orphans, name)
		}
	}
	if len(orphans) != 0 {
		sort.Strings(orphans)
		return nil, nil, fmt.Errorf("table %s is not listed in %s: query-api would not serve its rows", strings.Join(orphans, ", "), registrationTablesVar)
	}
	if len(rows) == 0 {
		return nil, nil, fmt.Errorf("found no registration row in %s -- this tool needs updating, not the caller silently getting zero documents", dir)
	}
	return tables, rows, nil
}

func registrationRowOf(fset *token.FileSet, table string, expr ast.Expr) (registrationRow, error) {
	at := fset.Position(expr.Pos()).String()
	row := registrationRow{at: at}
	literal, ok := expr.(*ast.CompositeLit)
	if !ok || (literal.Type != nil && !isRegistrationType(literal.Type)) {
		return row, fmt.Errorf("%s: a row of %s is a %T, not a documentRegistration{...} literal", at, table, expr)
	}
	seen := map[string]bool{}
	for _, element := range literal.Elts {
		kv, ok := element.(*ast.KeyValueExpr)
		if !ok {
			return row, fmt.Errorf("%s: an unkeyed row in %s: write Operation:, Current: and Legacy: by name", at, table)
		}
		key, ok := kv.Key.(*ast.Ident)
		if !ok {
			return row, fmt.Errorf("%s: a row of %s has a %T key", at, table, kv.Key)
		}
		if seen[key.Name] {
			return row, fmt.Errorf("%s: a row of %s names field %s twice", at, table, key.Name)
		}
		seen[key.Name] = true
		switch key.Name {
		case "Operation":
			lit, ok := kv.Value.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return row, fmt.Errorf("%s: Operation is not a string literal (got %T)", at, kv.Value)
			}
			operation, err := strconv.Unquote(lit.Value)
			if err != nil {
				return row, fmt.Errorf("%s: Operation: unquote: %w", at, err)
			}
			row.operation = operation
		case "Current":
			ident, ok := kv.Value.(*ast.Ident)
			if !ok {
				return row, fmt.Errorf("%s: Current is not a bare identifier (got %T) -- this tool cannot resolve it to a registered*Document const", at, kv.Value)
			}
			row.current = ident.Name
		case "Legacy":
			list, ok := kv.Value.(*ast.CompositeLit)
			if !ok || !isSliceOf(list.Type, isStringType) {
				return row, fmt.Errorf("%s: Legacy is not a []string literal (got %T)", at, kv.Value)
			}
			if len(list.Elts) == 0 {
				return row, fmt.Errorf("%s: Legacy is present but empty: drop the field", at)
			}
			for _, item := range list.Elts {
				ident, ok := item.(*ast.Ident)
				if !ok {
					return row, fmt.Errorf("%s: a Legacy element is not a bare identifier (got %T) -- this tool cannot resolve it to a registered*Document const", at, item)
				}
				row.legacy = append(row.legacy, ident.Name)
			}
		default:
			return row, fmt.Errorf("%s: a row of %s has unknown field %s", at, table, key.Name)
		}
	}
	if row.operation == "" {
		return row, fmt.Errorf("%s: a row of %s has no Operation", at, table)
	}
	if row.current == "" {
		return row, fmt.Errorf("%s: row %q has no Current", at, row.operation)
	}
	return row, nil
}

// refuseLateWrites is the round-5 codex finding (P2, 2026-08-30) carried to the tables: a write like
// `digestByOperation["runtimeOnly"] = digestHex(x)` or `table = append(table, row)` is valid Go and would register a
// document production actually serves that this tool can never discover, silently under-reporting the
// registered-document count. Any assignment to a table, to documentRegistrationTables or to a built map is refused,
// naming the line. digestByOperation, which newQueryHandlerWithEdge declares as a copy, may be bound once; a second
// binding is refused, as the single-file form of this tool refused a second assignment.
func refuseLateWrites(fset *token.FileSet, files []*ast.File, tables map[string]bool) error {
	var found error
	digestBoundAt := ""
	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			if found != nil {
				return false
			}
			assign, ok := n.(*ast.AssignStmt)
			if !ok {
				return true
			}
			for _, lhs := range assign.Lhs {
				root, bare := lhs, true
				for walking := true; walking; {
					switch e := root.(type) {
					case *ast.IndexExpr:
						root, bare = e.X, false
					case *ast.SelectorExpr:
						root, bare = e.X, false
					case *ast.StarExpr:
						root, bare = e.X, false
					case *ast.ParenExpr:
						root = e.X
					default:
						walking = false
					}
				}
				ident, ok := root.(*ast.Ident)
				if !ok {
					continue
				}
				pos := fset.Position(assign.Pos())
				if ident.Name == "digestByOperation" && bare {
					if digestBoundAt == "" {
						digestBoundAt = fmt.Sprintf("%s:%d", pos.Filename, pos.Line)
						continue
					}
					found = fmt.Errorf("%s:%d: found MORE THAN ONE assignment to an identifier named digestByOperation (the first is at %s) -- this tool requires exactly one, the copy of registeredDigestByOperation the routes serve; a second binding would serve a map this tool can never list. Rename the other one, or put the operation in a table row instead", pos.Filename, pos.Line, digestBoundAt)
					return false
				}
				if !tables[ident.Name] && ident.Name != registrationTablesVar && !builtMaps[ident.Name] {
					continue
				}
				written := ident.Name
				if !bare {
					written += "[...]"
				}
				found = fmt.Errorf("%s:%d: writes %s after its declaration -- query-api serves only the registration table rows and this tool reads only those; a later write would serve a document this tool can never list. Put the operation in a table row instead", pos.Filename, pos.Line, written)
				return false
			}
			return true
		})
		if found != nil {
			return found
		}
	}
	return nil
}
