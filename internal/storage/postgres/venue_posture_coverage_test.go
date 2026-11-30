package postgres

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// This guard exists because of a defect that reached CI three times over: an
// integration venue that builds its schema BY HAND, a posture manifest that
// grows a table, and nothing connecting the two until a container run fails
// with CheckDomainAuthorization's deliberately opaque "PostgreSQL readiness
// check failed".
//
// The concrete instance: #1529 added sync_run_unit_effect_snapshots to
// domainPosture (migration 0088) and a matching domain GRANT in
// riverstore.ApplyPinnedMigrations. That GRANT is guarded by
// `IF to_regclass(...) IS NOT NULL`, so in a venue that never CREATEs the
// table the grant is silently skipped, the readiness check fails closed, and
// the error names neither the table nor the venue. Three tests in two packages
// went red for one missing CREATE.
//
// The fix for that instance was two CREATE TABLE lines. This test is the fix
// for the CLASS: it fails at the next posture addition, in the fast unit lane
// with the table and package named, instead of at the next container run with
// an opaque readiness error. It needs no Docker on purpose -- a guard that
// only runs where the original failure ran would be no earlier than the
// failure it replaces.
//
// It is deliberately a SOURCE analysis rather than a runtime one. A runtime
// version could only re-discover what CheckDomainAuthorization already
// discovers, at the same moment, in the same job.

// venuePackagesWithoutSchema is the ONLY place a package that calls
// CheckDomainAuthorization may be exempt from the coverage requirement below,
// and every entry needs a real reason. The default for such a package is "it
// builds a venue and that venue must be complete"; discovery finding no
// CREATE TABLE in it is treated as a possible relocation of the DDL (which
// would silently un-cover the venue), not as self-evidently fine.
//
// A stale entry -- one naming a package that discovery no longer classifies
// this way -- FAILS, for the same reason INTEGRATION_DENYLIST entries do in
// ci/check_go.sh: an exemption list that drifts unnoticed is how the next
// gap gets pre-approved.
// It was empty until CHAOS-6901, which registered the one package that runs on
// the real migrated schema instead of building a venue. The one historical
// candidate for an entry was internal/domaingrants, whose grant_surface_test.go
// named CheckDomainAuthorization inside a message string and started no
// database -- discovery matches parsed CALL sites, so it was never enrolled and
// needed no exemption. That package was removed under CHAOS-3875.
var venuePackagesWithoutSchema = map[string]string{
	// CHAOS-6901: the `dho migrate roles` end-to-end proof runs on the REAL
	// migrated schema (pgschema.Apply), so there is no hand-built venue whose DDL
	// could fall behind domainPosture().
	"internal/rivermigrate/rolese2e": "runs on the real migrated schema (pgschema.Apply), no hand-built venue",
	// CHAOS-11335: the heavy worker's categorization opt-in read runs as the
	// domain role on the real migrated schema (pgschema.Apply).
	"internal/llmorgsettings": "runs on the real migrated schema (pgschema.Apply), no hand-built venue",
}

var createTablePattern = regexp.MustCompile(
	`(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?public\.([a-z0-9_]+)`,
)

var createFunctionPattern = regexp.MustCompile(
	`(?i)CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+public\.([a-z0-9_]+)\s*\(`,
)

// TestHandBuiltVenuesCreateEveryDomainPostureTable requires every package that
// gates a test on CheckDomainAuthorization to create every table
// domainPosture() declares. Discovery is repo-wide and inclusive: a venue
// added tomorrow is covered the day it is written, without anyone remembering
// to add it here.
func TestHandBuiltVenuesCreateEveryDomainPostureTable(t *testing.T) {
	root := repositoryRoot(t)
	required := requiredPostureTables()
	if len(required) == 0 {
		t.Fatal("domainPosture() declared no tables -- the extraction below is " +
			"reading the wrong thing, not a genuinely empty manifest")
	}

	packages := discoverDomainAuthorizationPackages(t, root)
	if len(packages) == 0 {
		t.Fatal("no package calls CheckDomainAuthorization from a test -- discovery " +
			"is broken (this repository has several), and a guard that silently " +
			"checks nothing reads exactly like a guard that passes")
	}

	exempt := map[string]bool{}
	for _, pkg := range packages {
		created := createdObjects(t, filepath.Join(root, pkg), createTablePattern)
		if len(created) == 0 {
			reason, allowed := venuePackagesWithoutSchema[pkg]
			if !allowed {
				t.Errorf("%s gates a test on CheckDomainAuthorization but creates no "+
					"tables of its own. Either its venue DDL moved (which un-covers it "+
					"from this guard -- point the guard at wherever it went) or it "+
					"genuinely has no venue, in which case add it to "+
					"venuePackagesWithoutSchema with the reason.", pkg)
				continue
			}
			exempt[pkg] = true
			t.Logf("%s: no venue schema, exempt (%s)", pkg, reason)
			continue
		}
		var missing []string
		for _, table := range required {
			if !created[table] {
				missing = append(missing, table)
			}
		}
		for _, gap := range venueFixtureGaps(venueDecls(t, filepath.Join(root, pkg)), required) {
			t.Errorf("%s: fixture %s", pkg, gap)
		}
		functions := createdObjects(t, filepath.Join(root, pkg), createFunctionPattern)
		for _, function := range requiredPostureFunctionNames() {
			if !functions[function] {
				t.Errorf("%s builds a venue by hand but never creates function public.%s, which "+
					"domainPosture() requires (RequiredFunctions). CheckDomainAuthorization fails "+
					"closed on a missing function, and ApplyPinnedMigrations' EXECUTE grant for it "+
					"is guarded by `IF to_regprocedure(...) IS NOT NULL`. Add a SECURITY DEFINER "+
					"CREATE FUNCTION with EXECUTE revoked from PUBLIC to this package's fixture.", pkg, function)
			}
		}
		for _, problem := range columnScopedVenueGaps(createdTableColumns(t, filepath.Join(root, pkg))) {
			t.Errorf("%s: %s. domainPosture() declares a column-scoped privilege on it "+
				"(ColumnScoped): ApplyPinnedMigrations' column GRANT fails on a missing "+
				"column and the readiness check cannot answer for it. Add the column to "+
				"this package's CREATE TABLE.", pkg, problem)
		}
		if len(missing) > 0 {
			t.Errorf("%s builds a venue by hand but never creates %v, which "+
				"domainPosture() requires. CheckDomainAuthorization fails closed on a "+
				"missing table, and ApplyPinnedMigrations' domain GRANT for it is "+
				"guarded by `IF to_regclass(...) IS NOT NULL`, so the venue reports the "+
				"opaque \"PostgreSQL readiness check failed\" instead. Add a CREATE "+
				"TABLE for each to this package's fixture.", pkg, missing)
			continue
		}
		t.Logf("%s: covers all %d required tables", pkg, len(required))
	}

	for pkg := range venuePackagesWithoutSchema {
		if !exempt[pkg] {
			t.Errorf("venuePackagesWithoutSchema names %q, which discovery did not "+
				"classify as a CheckDomainAuthorization package without schema -- a "+
				"stale exemption suppressing nothing, or a misspelled path", pkg)
		}
	}
}

// venueDecl is one top-level declaration of a package's tests: the tables its
// own string literals create and the same-package top-level names it refers to.
type venueDecl struct {
	file    string
	name    string
	created map[string]bool
	refs    map[string]bool
}

func venueDeclName(decl ast.Decl) []string {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Recv != nil {
			return nil
		}
		return []string{d.Name.Name}
	case *ast.GenDecl:
		var names []string
		for _, spec := range d.Specs {
			if v, ok := spec.(*ast.ValueSpec); ok {
				for _, id := range v.Names {
					names = append(names, id.Name)
				}
			}
		}
		return names
	}
	return nil
}

// venueDecls reads every top-level declaration of dir's _test.go files.
func venueDecls(t *testing.T, dir string) []venueDecl {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var decls []venueDecl
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if parseErr != nil {
			t.Fatalf("parse %s: %v", path, parseErr)
		}
		for _, decl := range file.Decls {
			names := venueDeclName(decl)
			if len(names) == 0 {
				continue
			}
			created := map[string]bool{}
			refs := map[string]bool{}
			ast.Inspect(decl, func(node ast.Node) bool {
				switch n := node.(type) {
				case *ast.Ident:
					refs[n.Name] = true
				case *ast.BasicLit:
					if n.Kind != token.STRING {
						return true
					}
					text, unquoteErr := strconv.Unquote(n.Value)
					if unquoteErr != nil {
						return true
					}
					for _, match := range createTablePattern.FindAllStringSubmatch(text, -1) {
						created[strings.ToLower(match[1])] = true
					}
				}
				return true
			})
			for _, name := range names {
				decls = append(decls, venueDecl{file: entry.Name(), name: name, created: created, refs: refs})
			}
		}
	}
	return decls
}

// venueFixtureGaps names, per fixture, the required tables it does not create.
// A fixture is a top-level declaration whose own literals CREATE a posture
// table, that no other such declaration builds on (those are building blocks,
// judged inside the fixture that uses them), and that a test calling
// CheckDomainAuthorization reaches by name. It is judged on its own tables plus
// those of the same-package declarations it reaches, so a harness composed from
// helpers is read whole while a sibling fixture's tables never cover it. A
// package's union can hide a fixture that lacks what another fixture creates.
func venueFixtureGaps(decls []venueDecl, required []string) []string {
	byName := map[string][]venueDecl{}
	for _, decl := range decls {
		byName[decl.name] = append(byName[decl.name], decl)
	}
	isRequired := map[string]bool{}
	for _, table := range required {
		isRequired[table] = true
	}
	reach := func(root venueDecl) (map[string]bool, map[string]bool) {
		tables := map[string]bool{}
		for table := range root.created {
			tables[table] = true
		}
		seen := map[string]bool{root.name: true}
		queue := []venueDecl{root}
		for len(queue) > 0 {
			current := queue[0]
			queue = queue[1:]
			for ref := range current.refs {
				if seen[ref] {
					continue
				}
				seen[ref] = true
				for _, next := range byName[ref] {
					for table := range next.created {
						tables[table] = true
					}
					queue = append(queue, next)
				}
			}
		}
		return tables, seen
	}
	owners := map[string]bool{}
	for _, decl := range decls {
		for table := range decl.created {
			if isRequired[table] {
				owners[decl.name] = true
			}
		}
	}
	builtOn := map[string]bool{}
	checked := map[string]bool{}
	for _, decl := range decls {
		_, seen := reach(decl)
		for name := range seen {
			if name != decl.name && owners[name] && owners[decl.name] {
				builtOn[name] = true
			}
			if decl.refs["CheckDomainAuthorization"] {
				checked[name] = true
			}
		}
	}
	var gaps []string
	for _, decl := range decls {
		if !owners[decl.name] || builtOn[decl.name] || !checked[decl.name] {
			continue
		}
		reached, _ := reach(decl)
		var missing []string
		for _, table := range required {
			if !reached[table] {
				missing = append(missing, table)
			}
		}
		if len(missing) > 0 {
			gaps = append(gaps, decl.file+" "+decl.name+" builds a venue by hand but never creates "+
				strings.Join(missing, ", ")+", which domainPosture() requires. A sibling "+
				"fixture creating them does not cover this one: CheckDomainAuthorization "+
				"fails closed per venue.")
		}
	}
	sort.Strings(gaps)
	return gaps
}

// requiredPostureTables is every table the domain role's readiness check
// touches: the RequiredTables manifest plus the tables behind its
// column-scoped privileges, which must equally exist for
// has_table_privilege() to answer at all. It reads domainPosture() directly
// rather than restating it -- a second hand-maintained list here would
// reintroduce the drift this guard exists to catch, one level up.
func requiredPostureTables() []string {
	posture := domainPosture()
	unique := map[string]bool{}
	for _, table := range posture.RequiredTables {
		unique[table.TableName] = true
	}
	for _, column := range posture.ColumnScoped {
		unique[column.TableName] = true
	}
	tables := make([]string, 0, len(unique))
	for table := range unique {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	return tables
}

// requiredPostureFunctionNames is the name part of every domainPosture()
// RequiredFunctions signature.
func requiredPostureFunctionNames() []string {
	var names []string
	for _, signature := range domainPosture().RequiredFunctions {
		names = append(names, signature[:strings.IndexByte(signature, '(')])
	}
	sort.Strings(names)
	return names
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	// internal/storage/postgres -> repository root.
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("resolved repository root %s has no go.mod: %v", root, err)
	}
	return root
}

// discoverDomainAuthorizationPackages returns every repository-relative
// directory holding a _test.go file that CALLS CheckDomainAuthorization. The
// match is on the parsed identifier, not on the file text, so naming the
// function in a comment or a doc string does not enrol a package that never
// runs the check.
func discoverDomainAuthorizationPackages(t *testing.T, root string) []string {
	t.Helper()
	found := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			// Every dot-directory in this repo is tooling output, not source:
			// .git and .venv were already enumerated here, and .gitlab-ci-local
			// (which caches a FULL copy of the tree under builds/.docker/) made
			// it three. A stale copy still parses, still calls
			// CheckDomainAuthorization, and is still missing whatever tables
			// domainPosture() has gained since it was cached -- so this test
			// false-reds on any machine that has run gitlab-ci-local, naming
			// packages that do not exist. Skipping the class beats extending
			// the list once per artifact directory anyone adds.
			if path != root && strings.HasPrefix(entry.Name(), ".") {
				return filepath.SkipDir
			}
			switch entry.Name() {
			case "vendor", "node_modules", "site", "docs":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		if !callsDomainAuthorization(t, path) {
			return nil
		}
		relative, relErr := filepath.Rel(root, filepath.Dir(path))
		if relErr != nil {
			return relErr
		}
		found[filepath.ToSlash(relative)] = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	packages := make([]string, 0, len(found))
	for pkg := range found {
		packages = append(packages, pkg)
	}
	sort.Strings(packages)
	return packages
}

func callsDomainAuthorization(t *testing.T, path string) bool {
	t.Helper()
	// Parsing WITHOUT comments is what makes this a call-site match: a file
	// that only discusses the check in prose never reaches ast.Ident.
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	called := false
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch function := call.Fun.(type) {
		case *ast.SelectorExpr:
			if function.Sel.Name == "CheckDomainAuthorization" {
				called = true
			}
		case *ast.Ident:
			if function.Name == "CheckDomainAuthorization" {
				called = true
			}
		}
		return !called
	})
	return called
}

// createdObjects collects the objects a package's tests create, reading only
// STRING LITERALS. A regex over raw file text would count a table named in a
// comment as created -- which is precisely the direction that must never be
// wrong here, since a false "created" reading silently exempts a real gap.
func createdObjects(t *testing.T, dir string, pattern *regexp.Regexp) map[string]bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	created := map[string]bool{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if parseErr != nil {
			t.Fatalf("parse %s: %v", path, parseErr)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				return true
			}
			text, unquoteErr := strconv.Unquote(literal.Value)
			if unquoteErr != nil {
				// A raw string with an embedded backtick cannot occur in Go, so
				// this only fires on a literal this walk should not see at all.
				return true
			}
			for _, match := range pattern.FindAllStringSubmatch(text, -1) {
				created[strings.ToLower(match[1])] = true
			}
			return true
		})
	}
	return created
}

var createTableStart = regexp.MustCompile(`(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?public\.([a-z0-9_]+)\s*\(`)

var tableConstraintWords = map[string]bool{
	"primary": true, "unique": true, "constraint": true, "check": true,
	"foreign": true, "exclude": true, "like": true,
}

// createdTableColumns reads, from the string literals of a package's tests, the
// column list of every CREATE TABLE public.x (...): one entry per statement.
func createdTableColumns(t *testing.T, dir string) map[string][][]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string][][]string{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if parseErr != nil {
			t.Fatalf("parse %s: %v", path, parseErr)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				return true
			}
			text, unquoteErr := strconv.Unquote(literal.Value)
			if unquoteErr != nil {
				return true
			}
			for _, match := range createTableStart.FindAllStringSubmatchIndex(text, -1) {
				table := strings.ToLower(text[match[2]:match[3]])
				tables[table] = append(tables[table], tableColumns(text[match[1]:]))
			}
			return true
		})
	}
	return tables
}

// tableColumns is the column names of the body that follows a CREATE TABLE's
// opening parenthesis, up to its matching close.
func tableColumns(body string) []string {
	var columns []string
	depth, start := 0, 0
	add := func(segment string) {
		fields := strings.Fields(segment)
		if len(fields) > 0 && !tableConstraintWords[strings.ToLower(fields[0])] {
			columns = append(columns, strings.ToLower(strings.Trim(fields[0], `"`)))
		}
	}
	for i, r := range body {
		switch r {
		case '(':
			depth++
		case ')':
			if depth == 0 {
				add(body[start:i])
				return columns
			}
			depth--
		case ',':
			if depth == 0 {
				add(body[start:i])
				start = i + 1
			}
		}
	}
	return columns
}

// columnScopedVenueGaps names every CREATE TABLE of a column-scoped table that
// lacks a column domainPosture() scopes a privilege to.
func columnScopedVenueGaps(created map[string][][]string) []string {
	required := map[string][]string{}
	for _, column := range domainPosture().ColumnScoped {
		required[column.TableName] = append(required[column.TableName], column.ColumnName)
	}
	var gaps []string
	tables := make([]string, 0, len(required))
	for table := range required {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	for _, table := range tables {
		for _, columns := range created[table] {
			have := map[string]bool{}
			for _, column := range columns {
				have[column] = true
			}
			var missing []string
			for _, column := range required[table] {
				if !have[column] && !slices.Contains(missing, column) {
					missing = append(missing, column)
				}
			}
			if len(missing) > 0 {
				gaps = append(gaps, "a CREATE TABLE public."+table+" lacks column(s) "+strings.Join(missing, ", "))
			}
		}
	}
	return gaps
}

func TestAVenueFixtureMissingAPostureTableIsNamedEvenWhenASiblingCreatesIt(t *testing.T) {
	required := []string{"t_a", "t_b", "t_c", "t_d"}
	dir := t.TempDir()
	full := "package p\n\nconst full = `CREATE TABLE public.t_a (id int); CREATE TABLE public.t_b (id int); CREATE TABLE public.t_c (id int); CREATE TABLE public.t_d (id int);`\n"
	planted := "package p\n\nconst planted = `CREATE TABLE public.t_a (id int); CREATE TABLE public.t_b (id int); CREATE TABLE public.t_c (id int);`\n"
	caller := "package p\n\nfunc TestX() { CheckDomainAuthorization(); _ = full; _ = planted }\n"
	narrow := "package p\n\nconst narrow = `CREATE TABLE public.t_a (id int);`\n"
	for name, src := range map[string]string{"full_test.go": full, "planted_test.go": planted, "narrow_test.go": narrow, "caller_test.go": caller} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	gaps := venueFixtureGaps(venueDecls(t, dir), required)
	if len(gaps) != 1 || !strings.HasPrefix(gaps[0], "planted_test.go planted ") || !strings.Contains(gaps[0], "t_d") {
		t.Fatalf("gaps = %v, want exactly one naming planted and t_d", gaps)
	}
}

func TestTheVenueColumnCheckReadsColumnListsAndNamesAGap(t *testing.T) {
	got := tableColumns("id uuid PRIMARY KEY, status text, amount numeric(10, 2), CONSTRAINT x UNIQUE (id, status)) more")
	if strings.Join(got, ",") != "id,status,amount" {
		t.Fatalf("tableColumns = %v", got)
	}
	gaps := columnScopedVenueGaps(map[string][][]string{
		"byo_llm_budget_reservations":  {{"id"}},
		"worker_job_completion_fences": {{"completion_key"}},
	})
	if len(gaps) != 1 || !strings.Contains(gaps[0], "byo_llm_budget_reservations") || !strings.Contains(gaps[0], "reconciled_at") {
		t.Fatalf("gaps = %v, want one naming byo_llm_budget_reservations and its Settle columns", gaps)
	}
}
