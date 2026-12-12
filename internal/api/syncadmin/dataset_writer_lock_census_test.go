package syncadmin

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// datasetWriterLockOwners names, for every writer of integration_datasets
// rows in datasetStateWriters, the function that takes the selection lock
// (providersync.LockIntegrationSelection, one hierarchy for every writer) and
// the call it makes to reach the writer. via is empty when the owner holds the
// row statement itself. The lock call must come BEFORE that statement or call
// in the owner's body.
var datasetWriterLockOwners = map[string]struct{ owner, via string }{
	"internal/api/syncadmin.applySelectionChange":          {"internal/api/syncadmin.handlers.updateSyncConfigTx", "saveSelection"},
	"internal/api/syncadmin.createPlannerManagedConfig":    {"internal/api/syncadmin.createPlannerManagedConfig", ""},
	"internal/api/syncadmin.repairPagerDutyDatasets":       {"internal/api/syncadmin.createPlannerManagedConfig", "repairPagerDutyOperationalIntegration"},
	"internal/api/integrationsadmin.handlers.applyDataset": {"internal/api/integrationsadmin.handlers.updateDatasets", "applyDataset"},
}

// datasetWriterLockExempt are the writers that do not take the lock, each
// with the proof.
var datasetWriterLockExempt = map[string]string{
	"internal/scheduler/sync.applyDomainPlanMutations": "runs inside the coordinator transaction, which already holds FOR UPDATE on the occurrence's configuration row; a save holds the selection lock and then updates that row, so a blocking selection lock here would close a cycle. Its statements are an insert-only security row (ON CONFLICT DO NOTHING) and the convergent PagerDuty repair",
	"internal/fixturescli.Seed":                        "the fixtures verb seeds a synthetic integration that no route can reach",
}

var selectionLockCalls = map[string]bool{
	"LockIntegrationSelection": true, "LockIntegrationSelections": true, "lockConfigSelections": true,
}

func callName(call *ast.CallExpr) string {
	switch fn := ast.Unparen(call.Fun).(type) {
	case *ast.Ident:
		return fn.Name
	case *ast.SelectorExpr:
		return fn.Sel.Name
	}
	return ""
}

// findFunction parses the non-test files of the package directory of
// "<dir>.<Recv.Name or Name>" and returns the declaration of the function (or
// method) whose astcensus.FuncName is the part after the directory.
func findFunction(t *testing.T, repoRoot, key string) *ast.FuncDecl {
	t.Helper()
	slash := strings.LastIndex(key, "/")
	cut := slash + 1 + strings.Index(key[slash+1:], ".")
	dir, name := key[:cut], key[cut+1:]
	files, err := filepath.Glob(filepath.Join(repoRoot, filepath.FromSlash(dir), "*.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no Go files under %s: nothing is measured", dir)
	}
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, declaration := range parsed.Decls {
			if function, ok := declaration.(*ast.FuncDecl); ok && astcensus.FuncName(function) == name && function.Body != nil {
				return function
			}
		}
	}
	t.Fatalf("function %s not found: nothing is measured", key)
	return nil
}

// positions returns the first position of a selection lock call and of the
// first row write (the statement literal when via is empty, else the call to
// via) in the function body; zero means not found.
func positions(function *ast.FuncDecl, via string) (lock, write token.Pos) {
	ast.Inspect(function.Body, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.CallExpr:
			name := callName(typed)
			if selectionLockCalls[name] && (lock == 0 || typed.Pos() < lock) {
				lock = typed.Pos()
			}
			if via != "" && name == via && (write == 0 || typed.Pos() < write) {
				write = typed.Pos()
			}
		case *ast.BasicLit:
			if via == "" && typed.Kind == token.STRING {
				if text, err := strconv.Unquote(typed.Value); err == nil && datasetStateWrite.MatchString(text) && (write == 0 || typed.Pos() < write) {
					write = typed.Pos()
				}
			}
		}
		return true
	})
	return lock, write
}

// lockCensusNames is the "<dir>.<Recv.Name or Name>" name of each row of the
// writer census: the key of datasetWriterLockOwners and
// datasetWriterLockExempt. Two rows that reduce to one name are refused: one
// writer would go unchecked.
func lockCensusNames(rows map[string]astcensus.Row) (map[string]bool, error) {
	names := map[string]bool{}
	for key := range rows {
		rel, _, _ := strings.Cut(key, " ")
		names[path.Dir(rel)+"."+functionOfKey(key)] = true
	}
	if len(names) != len(rows) {
		return nil, fmt.Errorf("the writer census has %d rows that reduce to %d names: a writer would go unchecked", len(rows), len(names))
	}
	return names, nil
}

// TestEveryDatasetWriterTakesTheSelectionLockFirst: each writer in the census
// is either exempt with a proof, or reached through an owner that takes the
// selection lock before the write. A function or call that is not found
// fails: it measured nothing.
func TestEveryDatasetWriterTakesTheSelectionLockFirst(t *testing.T) {
	_, file, _, ok := moduleroot.Caller(0)
	if !ok {
		t.Fatal("no caller file")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", ".."))
	var covered []string
	for writer, owned := range datasetWriterLockOwners {
		covered = append(covered, writer)
		lock, write := positions(findFunction(t, repoRoot, owned.owner), owned.via)
		switch {
		case write == 0:
			t.Errorf("%s: the owner %s has no write (via %q): nothing is measured", writer, owned.owner, owned.via)
		case lock == 0:
			t.Errorf("%s: the owner %s never takes the selection lock", writer, owned.owner)
		case lock > write:
			t.Errorf("%s: the owner %s takes the selection lock after the write", writer, owned.owner)
		}
	}
	for writer, proof := range datasetWriterLockExempt {
		covered = append(covered, writer)
		if strings.TrimSpace(proof) == "" {
			t.Errorf("exempt writer %s has no proof", writer)
		}
	}
	namedSet, err := lockCensusNames(datasetStateWriters)
	if err != nil {
		t.Fatal(err)
	}
	var named []string
	joined := 0
	for writer := range namedSet {
		named = append(named, writer)
	}
	for _, writer := range covered {
		if namedSet[writer] {
			joined++
		}
	}
	if joined == 0 {
		t.Fatal("the lock census joins no writer of the writer census: nothing is measured")
	}
	sort.Strings(covered)
	sort.Strings(named)
	if strings.Join(covered, "\n") != strings.Join(named, "\n") {
		t.Fatalf("the lock census and the writer census differ.\n lock  %v\n named %v", covered, named)
	}
	function := findFunction(t, repoRoot, "internal/api/syncadmin.lockConfigSelections")
	if lock, _ := positions(function, ""); lock == 0 {
		t.Error("lockConfigSelections does not take the shared selection lock")
	}
}

// plantTree writes files (repo-relative path -> source) in a temp tree and
// returns its root.
func plantTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, source := range files {
		target := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// TestLockCensusNamesKeepTheReceiver: two methods of one name in one package
// and a function of that name are three writers, each joined by its own name.
func TestLockCensusNamesKeepTheReceiver(t *testing.T) {
	rows := map[string]astcensus.Row{
		astcensus.Key("internal/x/a.go", "A.apply", datasetSetKind): {Count: 1, Why: "planted"},
		astcensus.Key("internal/x/b.go", "B.apply", datasetSetKind): {Count: 1, Why: "planted"},
		astcensus.Key("internal/x/c.go", "apply", datasetSetKind):   {Count: 1, Why: "planted"},
	}
	names, err := lockCensusNames(rows)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for name := range names {
		got = append(got, name)
	}
	sort.Strings(got)
	want := []string{"internal/x.A.apply", "internal/x.B.apply", "internal/x.apply"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("names:\n got  %v\n want %v", got, want)
	}
}

// TestLockCensusNamesRefuseACollapse: two rows that reduce to one name would
// leave one writer unchecked, so the join refuses them.
func TestLockCensusNamesRefuseACollapse(t *testing.T) {
	rows := map[string]astcensus.Row{
		astcensus.Key("internal/x/a.go", "apply", datasetSetKind): {Count: 1, Why: "planted"},
		astcensus.Key("internal/x/b.go", "apply", datasetSetKind): {Count: 1, Why: "planted"},
	}
	if names, err := lockCensusNames(rows); err == nil {
		t.Fatalf("want an error for %d rows that reduce to %d name, got nil", len(rows), len(names))
	}
}

// TestFindFunctionMatchesTheReceiver: a key with a receiver finds that method,
// and a key with none finds the function, not a method of the same name.
func TestFindFunctionMatchesTheReceiver(t *testing.T) {
	root := plantTree(t, map[string]string{
		"internal/x/x.go": "package x\n\ntype A struct{}\n\nfunc (A) apply() {}\n\ntype B struct{}\n\nfunc (*B) apply() {}\n\nfunc apply() {}\n",
	})
	for _, key := range []string{"internal/x.apply", "internal/x.A.apply", "internal/x.B.apply"} {
		if got := astcensus.FuncName(findFunction(t, root, key)); "internal/x."+got != key {
			t.Errorf("findFunction(%q) returned %s", key, got)
		}
	}
}
