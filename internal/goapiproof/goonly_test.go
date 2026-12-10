package goapiproof

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func defaultLedgerForTest(t *testing.T) *GoServedLedger {
	t.Helper()
	ledger, err := DefaultGoServedLedger()
	if err != nil {
		t.Fatalf("DefaultGoServedLedger: %v", err)
	}
	return ledger
}

// The ledger's guard tests exist in the tree. A renamed or deleted guard
// turns the ledger red, so a go-only receipt never cites a test that is gone.
func TestEveryLedgerGuardResolvesInTheTree(t *testing.T) {
	root := repoRootFromTest(t)
	ledger := defaultLedgerForTest(t)
	for _, entry := range ledger.Entries {
		for _, guard := range entry.Guards {
			if filepath.Ext(guard.File) == ".py" {
				continue
			}
			path := filepath.Join(root, filepath.FromSlash(guard.File))
			_, err := os.ReadFile(path)
			if err != nil {
				t.Errorf("%s: guard file %s: %v", entry.Operation, guard.File, err)
				continue
			}
			switch filepath.Ext(guard.File) {
			case ".go":
				if !strings.HasSuffix(guard.File, "_test.go") {
					t.Errorf("%s: guard %s is not in a _test.go file", entry.Operation, guard.File)
				}
				if !goTestFuncDeclared(t, path, guard.Test) {
					t.Errorf("%s: %s declares no func %s", entry.Operation, guard.File, guard.Test)
				}
			default:
				t.Errorf("%s: guard file %s is neither Go nor Python", entry.Operation, guard.File)
			}
		}
	}
}

func goTestFuncDeclared(t *testing.T, path, name string) bool {
	t.Helper()
	parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	for _, declaration := range parsed.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if ok && function.Recv == nil && function.Name.Name == name && strings.HasPrefix(name, "Test") {
			return true
		}
	}
	return false
}

// pythonFieldDeletedOutright are ledger operations with no Strawberry field left
// in schema.py at all: `home` (CHAOS-7070) was removed from the Python schema
// rather than left raising, so the ledger-vs-schema.py check skips it.
var pythonFieldDeletedOutright = map[string]bool{
	"home": true,
	// Go-only from their first day (or a document over a ledger root): no
	// Strawberry field ever raised the deletion error for them.
	"capacityCompletionDistribution": true,
	"coverageBaselines":              true,
	"coverageScopeBaseline":          true,
	"investmentBreakdownTeam":        true,
	"investmentBreakdownRepository":  true,
	"teamWorkItemBreakdown":          true,
	"investmentEvidenceQuality":      true,
	"sourceHealth":                   true,
	"testopsJobFailures":             true,
	"testopsTestWindow":              true,
}

func TestLedgerRejectsMalformedDocuments(t *testing.T) {
	valid := string(goServedLedgerJSON)
	var base map[string]any
	if err := json.Unmarshal(goServedLedgerJSON, &base); err != nil {
		t.Fatal(err)
	}
	mutate := func(change func(entry map[string]any, doc map[string]any)) []byte {
		var doc map[string]any
		_ = json.Unmarshal(goServedLedgerJSON, &doc)
		entry := doc["entries"].([]any)[0].(map[string]any)
		change(entry, doc)
		encoded, _ := json.Marshal(doc)
		return encoded
	}
	for name, raw := range map[string][]byte{
		"empty":                 nil,
		"trailing bytes":        []byte(valid + " {}"),
		"closing brace after":   []byte(valid + "}"),
		"closing bracket after": []byte(valid + "]"),
		"second document":       []byte(valid + valid),
		"unknown field":         []byte(strings.Replace(valid, `"entries"`, `"extra": 1, "entries"`, 1)),
		"no entries":            mutate(func(_, doc map[string]any) { doc["entries"] = []any{} }),
		"short sha":             mutate(func(e, _ map[string]any) { e["two_plane_ops_sha"] = "33ebad6b" }),
		"uppercase sha":         mutate(func(e, _ map[string]any) { e["two_plane_ops_sha"] = strings.ToUpper(e["two_plane_ops_sha"].(string)) }),
		"no guards":             mutate(func(e, _ map[string]any) { e["guards"] = []any{} }),
		"guard with a separator": mutate(func(e, _ map[string]any) {
			e["guards"] = []any{map[string]any{"file": "a_test.go", "test": "TestA,TestB"}}
		}),
		"guard with no file": mutate(func(e, _ map[string]any) { e["guards"] = []any{map[string]any{"file": " ", "test": "TestA"}} }),
		"duplicate guard": mutate(func(e, _ map[string]any) {
			g := map[string]any{"file": "a_test.go", "test": "TestA"}
			e["guards"] = []any{g, g}
		}),
		"operation with a separator": mutate(func(e, _ map[string]any) { e["operation"] = "a;b" }),
		"duplicate operation": mutate(func(e, doc map[string]any) {
			doc["entries"] = append(doc["entries"].([]any), e)
		}),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseGoServedLedger(raw); err == nil {
				t.Fatal("a malformed ledger was accepted")
			}
		})
	}
	if _, err := ParseGoServedLedger([]byte(valid)); err != nil {
		t.Fatalf("the shipped ledger is refused: %v", err)
	}
}

func TestCitationConstructorRefusesAnythingTheLedgerDoesNotName(t *testing.T) {
	ledger := defaultLedgerForTest(t)
	for _, operation := range []string{"", "notAnOperation", "capacityforecast", "capacityForecast ", "GO-ONLY:x"} {
		if _, err := NewGoOnlyCitation(ledger, operation); err == nil {
			t.Errorf("a citation was built for %q", operation)
		}
	}
	if _, err := NewGoOnlyCitation(nil, "capacityForecast"); err == nil {
		t.Error("a citation was built from a nil ledger")
	}
	for _, operation := range ledger.Operations() {
		citation, err := NewGoOnlyCitation(ledger, operation)
		if err != nil {
			t.Fatalf("%s: %v", operation, err)
		}
		parsed, err := ParseGoOnlyCitation(citation)
		if err != nil {
			t.Fatalf("%s: parse own citation %q: %v", operation, citation, err)
		}
		entry, _ := ledger.Entry(operation)
		if parsed.Operation != operation || parsed.TwoPlaneOpsSHA != entry.TwoPlaneOpsSHA || len(parsed.Guards) != len(entry.Guards) {
			t.Fatalf("%s: round trip lost a field: %+v", operation, parsed)
		}
		if !HasGoOnlyPrefix(citation) {
			t.Fatalf("%s: HasGoOnlyPrefix is false for its own citation", operation)
		}
	}
}

func TestCitationParserAcceptsOnlyTheCanonicalText(t *testing.T) {
	ledger := defaultLedgerForTest(t)
	good, _ := NewGoOnlyCitation(ledger, "capacityForecast")
	sha := strings.Repeat("a", 40)
	for name, citation := range map[string]string{
		"empty":            "",
		"no prefix":        strings.TrimPrefix(good, GoOnlyCitationPrefix),
		"lowercase prefix": strings.ToLower(GoOnlyCitationPrefix) + strings.TrimPrefix(good, GoOnlyCitationPrefix),
		"missing field":    GoOnlyCitationPrefix + "op=x;two_plane=" + sha,
		"extra field":      good + ";more=1",
		"reordered":        GoOnlyCitationPrefix + "two_plane=" + sha + ";op=x;guards=TestA",
		"short sha":        GoOnlyCitationPrefix + "op=x;two_plane=abc;guards=TestA",
		"no guard":         GoOnlyCitationPrefix + "op=x;two_plane=" + sha + ";guards=",
		"empty guard":      GoOnlyCitationPrefix + "op=x;two_plane=" + sha + ";guards=TestA,,TestB",
		"duplicate guard":  GoOnlyCitationPrefix + "op=x;two_plane=" + sha + ";guards=TestA,TestA",
		"blank guard":      GoOnlyCitationPrefix + "op=x;two_plane=" + sha + ";guards= ",
		"trailing blank":   good + " ",
		"leading blank":    " " + good,
	} {
		if _, err := ParseGoOnlyCitation(citation); err == nil {
			t.Errorf("%s: %q was parsed", name, citation)
		}
	}
	if _, err := ParseGoOnlyCitation(good); err != nil {
		t.Fatalf("own citation refused: %v", err)
	}
}

// The prefix is reserved in both directions. An ordinary citation can never
// carry it -- the writer refuses any prefixed value that is not the ledger's
// own, and the REST writer refuses it outright. The go-only arm can only emit
// the constructor's value.
func TestThePrefixIsReservedForTheLedgersOwnCitation(t *testing.T) {
	ledger := defaultLedgerForTest(t)
	own, _ := NewGoOnlyCitation(ledger, "capacityForecast")

	otherOp, _ := NewGoOnlyCitation(ledger, "throughputForecast")
	forged := strings.Replace(own, "guards=", "guards=TestForged,", 1)
	for name, c := range map[string]struct {
		operation, state string
		citations        []string
		ok               bool
	}{
		"own citation, mismatch":                 {"capacityForecast", TerminalStateMismatch, []string{own}, true},
		"no prefix anywhere":                     {"capacityForecast", TerminalStateMismatch, []string{"ABC-123"}, true},
		"no citations":                           {"capacityForecast", TerminalStateMatch, nil, true},
		"own citation on a match receipt":        {"capacityForecast", TerminalStateMatch, []string{own}, false},
		"own citation on unsupported":            {"capacityForecast", TerminalStateUnsupported, []string{own}, false},
		"another operation's citation":           {"capacityForecast", TerminalStateMismatch, []string{otherOp}, false},
		"forged guards":                          {"capacityForecast", TerminalStateMismatch, []string{forged}, false},
		"duplicated own guard":                   {"capacityForecast", TerminalStateMismatch, []string{own + "," + strings.Split(strings.SplitN(own, "guards=", 2)[1], ",")[0]}, false},
		"unparseable claim":                      {"capacityForecast", TerminalStateMismatch, []string{GoOnlyCitationPrefix + "x"}, false},
		"own citation plus an ordinary citation": {"capacityForecast", TerminalStateMismatch, []string{own, "ABC-123"}, false},
		"own citation twice":                     {"capacityForecast", TerminalStateMismatch, []string{own, own}, false},
		"lowercase claim":                        {"capacityForecast", TerminalStateMismatch, []string{strings.ToLower(own)}, false},
		"blank-led claim":                        {"capacityForecast", TerminalStateMismatch, []string{" " + own}, false},
		"operation not in the ledger":            {"testopsRisk", TerminalStateMismatch, []string{own}, false},
	} {
		err := ValidateGoOnlyReceiptCitations(ledger, c.operation, c.state, c.citations)
		if (err == nil) != c.ok {
			t.Errorf("%s: err=%v, want ok=%v", name, err, c.ok)
		}
	}
}

func mustJSON(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return string(encoded)
}

// unprovenLedger is a ledger with one operation that never had a two-plane run
// and one that did.
func unprovenLedger(t *testing.T, mutate func(*GoServedEntry)) []byte {
	t.Helper()
	entry := GoServedEntry{
		Operation:      "featureFlagTimeseries",
		UnprovenReason: "no flag-activation data in any venue, so no two-plane run compared a leaf; enable record cited",
		Guards:         []GoServedGuard{{File: "a_test.go", Test: "TestA"}},
	}
	if mutate != nil {
		mutate(&entry)
	}
	raw, err := json.Marshal(GoServedLedger{
		Entries: []GoServedEntry{
			{Operation: "capacityForecast", TwoPlaneOpsSHA: strings.Repeat("a", 40), Guards: []GoServedGuard{{File: "a_test.go", Test: "TestA"}}},
			entry,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestUnprovenEntryClaimsNoTwoPlaneSHA(t *testing.T) {
	ledger, err := ParseGoServedLedger(unprovenLedger(t, nil))
	if err != nil {
		t.Fatalf("a well-formed unproven entry: %v", err)
	}
	citation, err := NewGoOnlyCitation(ledger, "featureFlagTimeseries")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(citation, "two_plane=") || !strings.Contains(citation, "unproven=named_limit") {
		t.Fatalf("an unproven citation must not claim a two-plane match: %q", citation)
	}
	parsed, err := ParseGoOnlyCitation(citation)
	if err != nil || !parsed.Unproven || parsed.TwoPlaneOpsSHA != "" || parsed.String() != citation {
		t.Fatalf("round trip: %+v %v", parsed, err)
	}
	proven, _ := NewGoOnlyCitation(ledger, "capacityForecast")
	if p, err := ParseGoOnlyCitation(proven); err != nil || p.Unproven {
		t.Fatalf("a proven citation must stay proven: %+v %v", p, err)
	}
}

func TestUnprovenEntryRefusals(t *testing.T) {
	cases := map[string]func(*GoServedEntry){
		"sha and reason together": func(e *GoServedEntry) { e.TwoPlaneOpsSHA = strings.Repeat("b", 40) },
		"placeholder reason":      func(e *GoServedEntry) { e.UnprovenReason = "todo" },
		"no sha and no reason":    func(e *GoServedEntry) { e.UnprovenReason = "" },
	}
	for name, mutate := range cases {
		if _, err := ParseGoServedLedger(unprovenLedger(t, mutate)); err == nil {
			t.Errorf("%s: the ledger was accepted", name)
		}
	}
	// A citation may not claim both forms or neither.
	for name, citation := range map[string]string{
		"both":    GoOnlyCitationPrefix + "op=x;two_plane=" + strings.Repeat("a", 40) + ";unproven=named_limit;guards=TestA",
		"unknown": GoOnlyCitationPrefix + "op=x;unproven=other;guards=TestA",
	} {
		if _, err := ParseGoOnlyCitation(citation); err == nil {
			t.Errorf("%s: citation %q parsed", name, citation)
		}
	}
}

// CHAOS-6841: the three saved-report operations carry the build of the
// isolated two-plane run that first compared their leaves on non-empty data
// (65fffb90, the parent of the Python reports deletion): every receipt was a
// match or a mismatch with 0 differences outside the declared CHAOS-6103
// timestamp-spelling defect. They keep an enable_limit because a production
// proof can never compare a leaf (production holds no saved reports), and
// they name the real-database route test among their guards.
func TestSavedReportOperationsCarryTheIsolatedTwoPlaneRun(t *testing.T) {
	const build = "65fffb90e78942571e8a76ae65e4188bdecaeeca"
	const routeGuard = "TestSavedReportRoutes_ThroughTheSignedEnvelope"
	ledger := defaultLedgerForTest(t)
	for _, operation := range []string{"savedReports", "savedReport", "reportRuns"} {
		entry, ok := ledger.Entry(operation)
		if !ok {
			t.Fatalf("%s is not in the ledger", operation)
		}
		if entry.TwoPlaneOpsSHA != build || entry.UnprovenReason != "" {
			t.Errorf("%s: two_plane_ops_sha = %q, unproven_reason = %q; want the isolated run's build and no unproven reason", operation, entry.TwoPlaneOpsSHA, entry.UnprovenReason)
		}
		if strings.TrimSpace(entry.EnableLimit) == "" {
			t.Errorf("%s: no enable_limit; enable could no longer write a row for it (a production proof cannot compare a leaf)", operation)
		}
		named := false
		for _, guard := range entry.Guards {
			named = named || guard.Test == routeGuard
		}
		if !named {
			t.Errorf("%s does not name %s among its guards", operation, routeGuard)
		}
		citation, err := NewGoOnlyCitation(ledger, operation)
		if err != nil {
			t.Fatalf("%s: %v", operation, err)
		}
		if !strings.Contains(citation, "two_plane="+build) || strings.Contains(citation, unprovenCitationField) {
			t.Errorf("%s: citation %q is not the two-plane form", operation, citation)
		}
	}
}

// notGoServedByDesign are the proof-spec operations that need no ledger entry:
// mutations, which the go-edge proof refuses as document_is_not_a_query.
var notGoServedByDesign = map[string]bool{
	"cloneSavedReport":  true,
	"createSavedReport": true,
	"deleteSavedReport": true,
	"triggerReport":     true,
	"updateSavedReport": true,
}

// Every proof-spec operation is in the go-served ledger or named above as a
// mutation. A new served root that is in neither is refused by the go-edge
// proof (go_edge_operation_not_in_the_go_served_ledger), which blocks its
// class receipt and its enablement (CHAOS-8957: sourceHealth).
func TestEveryProofSpecOperationIsInTheLedgerOrAMutation(t *testing.T) {
	ledger := defaultLedgerForTest(t)
	for _, operation := range KnownOperations() {
		_, listed := ledger.Entry(operation)
		switch {
		case listed && notGoServedByDesign[operation]:
			t.Errorf("%s is a mutation exemption and also in the ledger: drop the exemption", operation)
		case !listed && !notGoServedByDesign[operation]:
			t.Errorf("%s has a proof spec but no go-served ledger entry: add it to goserved_ledger.json (or name it a mutation here)", operation)
		}
	}
	for operation := range notGoServedByDesign {
		if _, err := SpecFor(operation); err != nil {
			t.Errorf("exemption %s has no proof spec: %v", operation, err)
		}
	}
}
