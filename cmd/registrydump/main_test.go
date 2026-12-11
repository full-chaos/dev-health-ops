package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
)

// writeFixtures writes each named source into one temp directory, a fixture package, and returns the directory.
// enumerate only parses (go/parser), never type-checks, so a fixture needs only valid syntax: no digestHex, no
// documentRegistration type.
func writeFixtures(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, src := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o644); err != nil {
			t.Fatalf("write fixture: %v", err)
		}
	}
	return dir
}

// writeFixture writes src as query_route.go, the one file of a fixture package.
func writeFixture(t *testing.T, src string) string {
	t.Helper()
	return writeFixtures(t, map[string]string{"query_route.go": src})
}

const fooFileSrc = `package server

const registeredFooDocument = "query Foo { foo }"

var fooDocumentRegistrations = []documentRegistration{
	{Operation: "Foo", Current: registeredFooDocument},
}
`

const barFileSrc = `package server

const registeredBarDocument = "query Bar { bar }"

var barDocumentRegistrations = []documentRegistration{
	{Operation: "Bar", Current: registeredBarDocument},
}

var documentRegistrationTables = [][]documentRegistration{
	fooDocumentRegistrations,
	barDocumentRegistrations,
}
`

func twoFilePackage(t *testing.T) string {
	t.Helper()
	return writeFixtures(t, map[string]string{"query_route.go": fooFileSrc, "query_documents.go": barFileSrc})
}

// TestEnumerate_HappyPath pins the ordinary case: consts and tables in two
// files of one package, each const named by exactly one row; enumerate
// returns one row per const with the right operation/document/const_name.
// This is the case the whole tool exists to get right on every run against
// the real package -- a change here is a real regression, not a tightened
// check.
func TestEnumerate_HappyPath(t *testing.T) {
	docs, err := enumerate(twoFilePackage(t))
	if err != nil {
		t.Fatalf("enumerate: unexpected error: %v", err)
	}
	if len(docs) != 2 {
		t.Fatalf("enumerate: got %d docs, want 2: %+v", len(docs), docs)
	}
	byOp := map[string]registeredDocument{}
	for _, d := range docs {
		byOp[d.Operation] = d
	}
	foo, ok := byOp["Foo"]
	if !ok {
		t.Fatalf("enumerate: missing operation Foo in %+v", docs)
	}
	if foo.Document != "query Foo { foo }" || foo.ConstName != "registeredFooDocument" {
		t.Errorf("enumerate: Foo row = %+v, want document/const_name matched", foo)
	}
	bar, ok := byOp["Bar"]
	if !ok {
		t.Fatalf("enumerate: missing operation Bar in %+v", docs)
	}
	if bar.Document != "query Bar { bar }" || bar.ConstName != "registeredBarDocument" {
		t.Errorf("enumerate: Bar row = %+v, want document/const_name matched", bar)
	}
}

// TestEnumerate_DigestField pins CHAOS-4696's addition: each row's Digest
// is computed by importing internal/digest (the SAME function
// query_route.go's digestHex wraps), not a second hand-typed
// sha256(TrimSpace(...)) in this tool -- so a caller consuming
// registrydump's JSON (scripts/graphql-wire-parity.ts in the web repo)
// compares against the exact digest the real running route computes.
func TestEnumerate_DigestField(t *testing.T) {
	src := `package server

const registeredFooDocument = "query Foo { foo }"

var routeDocumentRegistrations = []documentRegistration{
	{Operation: "Foo", Current: registeredFooDocument},
}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`
	docs, err := enumerate(writeFixture(t, src))
	if err != nil {
		t.Fatalf("enumerate: unexpected error: %v", err)
	}
	if len(docs) != 1 {
		t.Fatalf("enumerate: got %d docs, want 1: %+v", len(docs), docs)
	}
	want := digest.Document("query Foo { foo }")
	if docs[0].Digest != want {
		t.Fatalf("enumerate: Digest = %s, want %s (digest.Document of the literal document text)", docs[0].Digest, want)
	}
}

// TestEnumerate_GroupedConstDecl pins the `const A, B = "x", "y"` form
// (regression coverage for the grouped-declaration gap the doc comment
// above documentConsts' loop describes finding by codex review).
func TestEnumerate_GroupedConstDecl(t *testing.T) {
	src := `package server

const registeredFooDocument, registeredBarDocument = "query Foo { foo }", "query Bar { bar }"

var routeDocumentRegistrations = []documentRegistration{
	{Operation: "Foo", Current: registeredFooDocument},
	{Operation: "Bar", Current: registeredBarDocument},
}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`
	docs, err := enumerate(writeFixture(t, src))
	if err != nil {
		t.Fatalf("enumerate: unexpected error: %v", err)
	}
	if len(docs) != 2 {
		t.Fatalf("enumerate: got %d docs, want 2: %+v", len(docs), docs)
	}
}

// TestEnumerate_OrphanConst pins the "const with no row" cross-check: a
// registered*Document const no registration row names must fail loudly,
// not silently vanish.
func TestEnumerate_OrphanConst(t *testing.T) {
	dir := writeFixtures(t, map[string]string{
		"query_route.go":     fooFileSrc + "\nconst registeredOrphanDocument = \"query Orphan { orphan }\"\n",
		"query_documents.go": barFileSrc,
	})
	_, err := enumerate(dir)
	if err == nil {
		t.Fatal("enumerate: expected an error for an orphaned registered*Document const, got nil")
	}
	if !strings.Contains(err.Error(), "registeredOrphanDocument") {
		t.Errorf("enumerate: error %q does not name the orphaned const", err.Error())
	}
}

// TestEnumerate_UnresolvableMapEntry pins the other direction of the same
// cross-check: a row naming a const that does not exist among the
// registered*Document consts.
func TestEnumerate_UnresolvableMapEntry(t *testing.T) {
	dir := writeFixtures(t, map[string]string{
		"query_route.go": strings.Replace(fooFileSrc, `{Operation: "Foo", Current: registeredFooDocument},`, `{Operation: "Foo", Current: registeredFooDocument},
	{Operation: "Ghost", Current: registeredGhostDocument},`, 1),
		"query_documents.go": barFileSrc,
	})
	_, err := enumerate(dir)
	if err == nil {
		t.Fatal("enumerate: expected an error for a row naming an unknown const, got nil")
	}
	if !strings.Contains(err.Error(), "registeredGhostDocument") || !strings.Contains(err.Error(), "not found among registered") {
		t.Errorf("enumerate: error %q does not clearly name the unresolvable const", err.Error())
	}
}

// TestEnumerate_PostLiteralWrite_FailsLoudly is the round-5 codex finding
// (P2, 2026-08-30), carried to the tables: a write like
// `digestByOperation["runtimeOnly"] = digestHex(registeredRuntimeDocument)`
// is valid Go and would serve an operation no table lists, so this tool
// would silently discover fewer documents than the route serves. It must
// fail loudly, naming the file and the exact line of the offending write.
func TestEnumerate_PostLiteralWrite_FailsLoudly(t *testing.T) {
	src := `package server

const registeredFooDocument = "query Foo { foo }"
const registeredRuntimeDocument = "query Runtime { runtime }"

var routeDocumentRegistrations = []documentRegistration{{Operation: "Foo", Current: registeredFooDocument}}

func newQueryHandler() {
	digestByOperation := maps.Clone(registeredDigestByOperation)
	digestByOperation["runtimeOnly"] = digestHex(registeredRuntimeDocument)
	_ = digestByOperation
}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`
	docs, err := enumerate(writeFixture(t, src))
	if err == nil {
		t.Fatalf("enumerate: expected an error for a digestByOperation write, got docs=%+v", docs)
	}
	if !strings.Contains(err.Error(), "digestByOperation[") {
		t.Errorf("enumerate: error %q does not name the offending write", err.Error())
	}
	if !strings.Contains(err.Error(), "after its declaration") {
		t.Errorf("enumerate: error %q does not explain the late-write problem", err.Error())
	}
	// The offending statement is on line 10 of the fixture above. Pin the
	// exact line so this test would catch a regression that reports the
	// WRONG line just as surely as one that reports no error at all.
	wantLine := "query_route.go:10:"
	if !strings.Contains(err.Error(), wantLine) {
		t.Errorf("enumerate: error %q does not cite %s (got a different line, or none)", err.Error(), wantLine)
	}
}

// TestEnumerate_PostLiteralWrite_CompoundAssignment pins that the same
// loud failure fires for a compound-assignment form
// (`registeredDigestByOperation["x"] += y`), not only a plain `=` -- the
// AssignStmt node covers both under different Tok values, and this tool's
// guard must not accidentally key off Tok.
func TestEnumerate_PostLiteralWrite_CompoundAssignment(t *testing.T) {
	src := `package server

const registeredFooDocument = "query Foo { foo }"

var routeDocumentRegistrations = []documentRegistration{{Operation: "Foo", Current: registeredFooDocument}}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}

func init() {
	registeredDigestByOperation["Foo"] += "-suffix"
}
`
	_, err := enumerate(writeFixture(t, src))
	if err == nil {
		t.Fatal("enumerate: expected an error for a compound-assignment write, got nil")
	}
	if !strings.Contains(err.Error(), "registeredDigestByOperation[") || !strings.Contains(err.Error(), "after its declaration") {
		t.Errorf("enumerate: error %q does not explain the late-write problem", err.Error())
	}
}

// TestEnumerate_KillProof_RemovingPostLiteralWriteRestoresPass is the
// paired kill/restore proof: mutate a passing fixture by adding a write to
// legacyDigestsByOperation (watch enumerate fail, naming it), then remove
// it (watch enumerate pass again) -- proving the guard actually
// distinguishes the two states rather than always failing or always
// passing.
func TestEnumerate_KillProof_RemovingPostLiteralWriteRestoresPass(t *testing.T) {
	clean := `package server

const registeredFooDocument = "query Foo { foo }"

var routeDocumentRegistrations = []documentRegistration{{Operation: "Foo", Current: registeredFooDocument}}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`
	mutated := clean + `
func init() {
	legacyDigestsByOperation["Foo"] = nil
}
`
	docs, err := enumerate(writeFixture(t, clean))
	if err != nil {
		t.Fatalf("clean fixture: unexpected error: %v", err)
	}
	if len(docs) != 1 {
		t.Fatalf("clean fixture: got %d docs, want 1: %+v", len(docs), docs)
	}

	_, err = enumerate(writeFixture(t, mutated))
	if err == nil || !strings.Contains(err.Error(), "legacyDigestsByOperation[") {
		t.Fatalf("mutated fixture: expected the legacyDigestsByOperation write to be rejected, got %v", err)
	}

	docsAgain, err := enumerate(writeFixture(t, clean))
	if err != nil {
		t.Fatalf("restored fixture: unexpected error: %v", err)
	}
	if len(docsAgain) != 1 {
		t.Fatalf("restored fixture: got %d docs, want 1: %+v", len(docsAgain), docsAgain)
	}
}

// TestEnumerate_NonLiteralAssignment pins that a table built by something
// other than a composite literal (e.g. a function call) is rejected -- this
// tool only understands a literal []documentRegistration{...}.
func TestEnumerate_NonLiteralAssignment(t *testing.T) {
	src := `package server

func buildRows() []documentRegistration { return nil }

var routeDocumentRegistrations = buildRows()

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`
	_, err := enumerate(writeFixture(t, src))
	if err == nil {
		t.Fatal("enumerate: expected an error for a non-literal table, got nil")
	}
	if !strings.Contains(err.Error(), "routeDocumentRegistrations") || !strings.Contains(err.Error(), "not a []documentRegistration composite literal") {
		t.Errorf("enumerate: error %q does not explain the non-literal problem", err.Error())
	}
}

// TestEnumerate_NoAggregateFound pins that a package with no
// documentRegistrationTables var fails loudly rather than enumerating zero
// documents silently.
func TestEnumerate_NoAggregateFound(t *testing.T) {
	_, err := enumerate(writeFixture(t, fooFileSrc))
	if err == nil {
		t.Fatal("enumerate: expected an error when documentRegistrationTables is never declared, got nil")
	}
	if !strings.Contains(err.Error(), "found no documentRegistrationTables") {
		t.Errorf("enumerate: error %q does not explain the missing aggregate", err.Error())
	}
}

// TestEnumerate_KindField pins CHAOS-6803: each row carries the registered
// document's operation type, read from the parsed document, and a document
// whose kind cannot be stated fails the enumeration instead of counting as a
// query.
func TestEnumerate_KindField(t *testing.T) {
	src := `package server

const registeredReadDocument = "query Read { read }"
const registeredWriteDocument = "mutation Write($x: Int!) { write(x: $x) }"

var routeDocumentRegistrations = []documentRegistration{
	{Operation: "read", Current: registeredReadDocument},
	{Operation: "write", Current: registeredWriteDocument},
}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`
	docs, err := enumerate(writeFixture(t, src))
	if err != nil {
		t.Fatalf("enumerate: %v", err)
	}
	kinds := map[string]string{}
	for _, d := range docs {
		kinds[d.Operation] = d.Kind
	}
	if kinds["read"] != "query" || kinds["write"] != "mutation" || len(kinds) != 2 {
		t.Fatalf("kinds = %v, want read=query write=mutation", kinds)
	}

	for name, document := range map[string]string{
		"subscription": "subscription S { s }",
		"unparseable":  "mutation {",
		"two ops":      "query A { a } mutation B { b }",
	} {
		bad := `package server

const registeredBadDocument = "` + document + `"

var routeDocumentRegistrations = []documentRegistration{{Operation: "bad", Current: registeredBadDocument}}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`
		if _, err := enumerate(writeFixture(t, bad)); err == nil {
			t.Errorf("%s: enumerate accepted a document whose kind cannot be stated", name)
		}
	}
}

func enumerateRefuses(t *testing.T, dir, want string) {
	t.Helper()
	docs, err := enumerate(dir)
	if err == nil {
		t.Fatalf("enumerate succeeded (%d docs), want an error containing %q", len(docs), want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error %q does not contain %q", err, want)
	}
}

func TestEnumerate_TwoAggregatesRefused(t *testing.T) {
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go":     fooFileSrc + "\nvar moreDocumentRegistrationTables = [][]documentRegistration{fooDocumentRegistrations}\n",
		"query_documents.go": barFileSrc,
	}), "exactly one [][]documentRegistration var")
}

func TestEnumerate_DuplicateOperationAcrossFiles(t *testing.T) {
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go":     fooFileSrc,
		"query_documents.go": strings.Replace(barFileSrc, `Operation: "Bar"`, `Operation: "Foo"`, 1),
	}), `operation "Foo" is registered twice`)
}

func TestEnumerate_OrphanTableRefused(t *testing.T) {
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go":     fooFileSrc,
		"query_documents.go": strings.Replace(barFileSrc, "\tbarDocumentRegistrations,\n", "", 1),
	}), "table barDocumentRegistrations is not listed in documentRegistrationTables")
}

func TestEnumerate_AppendToATableRefused(t *testing.T) {
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go": fooFileSrc + `
func init() {
	fooDocumentRegistrations = append(fooDocumentRegistrations, documentRegistration{Operation: "Late", Current: registeredFooDocument})
}
`,
		"query_documents.go": barFileSrc,
	}), "writes fooDocumentRegistrations after its declaration")
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go": fooFileSrc + `
func init() {
	documentRegistrationTables[0] = nil
}
`,
		"query_documents.go": barFileSrc,
	}), "writes documentRegistrationTables[...] after its declaration")
}

func TestEnumerate_UnkeyedRowRefused(t *testing.T) {
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go":     strings.Replace(fooFileSrc, `{Operation: "Foo", Current: registeredFooDocument}`, `{"Foo", registeredFooDocument, nil}`, 1),
		"query_documents.go": barFileSrc,
	}), "unkeyed")
}

func TestEnumerate_ConstDeclaredInTwoFilesRefused(t *testing.T) {
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go":     fooFileSrc,
		"query_documents.go": barFileSrc + "\nconst registeredFooDocument = \"query Foo { foo }\"\n",
	}), "const registeredFooDocument is declared twice")
}

func TestEnumerate_TestFilesAreIgnored(t *testing.T) {
	dir := writeFixtures(t, map[string]string{
		"query_route.go":     fooFileSrc,
		"query_documents.go": barFileSrc,
		"query_route_test.go": `package server

const registeredTestOnlyDocument = "query TestOnly { t }"

var testDocumentRegistrations = []documentRegistration{{Operation: "TestOnly", Current: registeredTestOnlyDocument}}

func init() {
	fooDocumentRegistrations = nil
}
`,
	})
	docs, err := enumerate(dir)
	if err != nil {
		t.Fatalf("enumerate read a _test.go file: %v", err)
	}
	if len(docs) != 2 {
		t.Fatalf("got %d docs, want the 2 of the non-test files: %+v", len(docs), docs)
	}
}

func TestEnumerate_OtherPackageFileRefused(t *testing.T) {
	enumerateRefuses(t, writeFixtures(t, map[string]string{
		"query_route.go":     fooFileSrc,
		"query_documents.go": barFileSrc,
		"zz_other.go":        "package other\n",
	}), "is package other")
}

func runDump(t *testing.T, args ...string) (int, []byte, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.Bytes(), stderr.String()
}

// -file names a file of the package and means its directory: the web repo's graphql-wire-parity script still calls
// `-file internal/queryapi/server/query_route.go`.
func TestFileFlagReadsTheWholeDirectory(t *testing.T) {
	dir := twoFilePackage(t)
	dirCode, dirOut, dirErr := runDump(t, "-dir", dir)
	fileCode, fileOut, fileErr := runDump(t, "-file", filepath.Join(dir, "query_route.go"))
	if dirCode != 0 || fileCode != 0 {
		t.Fatalf("-dir exit %d (%s), -file exit %d (%s); want 0 and 0", dirCode, dirErr, fileCode, fileErr)
	}
	if !bytes.Equal(dirOut, fileOut) {
		t.Fatalf("-file output differs from -dir output:\n-dir:  %s\n-file: %s", dirOut, fileOut)
	}
	if !bytes.Contains(fileOut, []byte(`"operation": "Bar"`)) {
		t.Fatalf("-file query_route.go did not read query_documents.go: %s", fileOut)
	}

	for name, args := range map[string][]string{
		"both flags":       {"-dir", dir, "-file", filepath.Join(dir, "query_route.go")},
		"no flag":          {},
		"a missing file":   {"-file", filepath.Join(dir, "nope.go")},
		"a test file":      {"-file", filepath.Join(dir, "query_route_test.go")},
		"a non-Go file":    {"-file", filepath.Join(dir, "README.md")},
		"an unknown flag":  {"-files", dir},
		"a missing folder": {"-dir", filepath.Join(dir, "nope")},
	} {
		if code, out, _ := runDump(t, args...); code == 0 || len(out) != 0 {
			t.Errorf("%s: exit %d with %d bytes of output, want a non-zero exit and no output", name, code, len(out))
		}
	}
}

func TestTheRealPackageDumpsTheSameBytesWithFileAndDir(t *testing.T) {
	dir := filepath.Join("..", "..", "internal", "queryapi", "server")
	dirCode, dirOut, dirErr := runDump(t, "-dir", dir)
	fileCode, fileOut, fileErr := runDump(t, "-file", filepath.Join(dir, "query_route.go"))
	if dirCode != 0 || fileCode != 0 {
		t.Fatalf("-dir exit %d (%s), -file exit %d (%s); want 0 and 0", dirCode, dirErr, fileCode, fileErr)
	}
	if len(dirOut) == 0 || !bytes.Contains(dirOut, []byte(`"operation": "home"`)) {
		t.Fatalf("-dir %s listed no home document: %d bytes", dir, len(dirOut))
	}
	if !bytes.Equal(dirOut, fileOut) {
		t.Fatalf("-file %s/query_route.go and -dir %s differ: %d and %d bytes", dir, dir, len(fileOut), len(dirOut))
	}
}

const rebindFixtureHead = `package server

const registeredFooDocument = "query Foo { foo }"

var routeDocumentRegistrations = []documentRegistration{{Operation: "Foo", Current: registeredFooDocument}}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`

func enumerateRefusesExactly(t *testing.T, dir, want string) {
	t.Helper()
	docs, err := enumerate(dir)
	if err == nil {
		t.Fatalf("enumerate succeeded (%d docs), want the error %q", len(docs), want)
	}
	if err.Error() != want {
		t.Fatalf("error:\n  got:  %s\n  want: %s", err, want)
	}
}

// newQueryHandlerWithEdge binds digestByOperation once, to its copy of registeredDigestByOperation. A second binding
// would serve a map no table lists, so it is refused, as the base refused a second assignment.
func TestEnumerate_RebindOfDigestByOperationRefused(t *testing.T) {
	dir := writeFixture(t, rebindFixtureHead+`
func newQueryHandlerWithEdge() {
	digestByOperation := maps.Clone(registeredDigestByOperation)
	digestByOperation = withExtra(digestByOperation)
	_ = digestByOperation
}
`)
	path := filepath.Join(dir, "query_route.go")
	enumerateRefusesExactly(t, dir, path+":11: found MORE THAN ONE assignment to an identifier named digestByOperation (the first is at "+
		path+":10) -- this tool requires exactly one, the copy of registeredDigestByOperation the routes serve; a second binding would serve a map this tool can never list. Rename the other one, or put the operation in a table row instead")
}

func TestEnumerate_RebindOfLegacyDigestsByOperationRefused(t *testing.T) {
	dir := writeFixture(t, rebindFixtureHead+`
func init() {
	legacyDigestsByOperation = withExtraLegacy(legacyDigestsByOperation)
}
`)
	enumerateRefusesExactly(t, dir, filepath.Join(dir, "query_route.go")+":10: writes legacyDigestsByOperation after its declaration -- query-api serves only the registration table rows and this tool reads only those; a later write would serve a document this tool can never list. Put the operation in a table row instead")
}

// A missing or bad -dir is flag misuse just as a missing -file is: exit 2, nothing on stdout.
func TestABadDirOrFileExitsTwo(t *testing.T) {
	dir := twoFilePackage(t)
	for name, args := range map[string][]string{
		"a missing -dir":  {"-dir", filepath.Join(dir, "nope")},
		"a file as -dir":  {"-dir", filepath.Join(dir, "query_route.go")},
		"a missing -file": {"-file", filepath.Join(dir, "nope", "query_route.go")},
		"a missing file":  {"-file", filepath.Join(dir, "nope.go")},
	} {
		if code, out, stderr := runDump(t, args...); code != 2 || len(out) != 0 {
			t.Errorf("%s: exit %d with %d bytes of output (%s), want exit 2 and no output", name, code, len(out), stderr)
		}
	}
}
