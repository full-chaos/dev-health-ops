package syncadmin

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	datasetSetKind       = "sets integration_datasets.is_enabled"
	datasetUnstampedKind = "sets integration_datasets.is_enabled without state_changed_at/by"
)

// datasetStateWriters is every Go function of the production tree that
// executes a statement able to set integration_datasets.is_enabled: an
// INSERT into the table, or an UPDATE that sets the column. The dataset row
// is the single owner of "which datasets run" (CHAOS-8816), so a new writer
// is a design change: it is added here on purpose, with its reason, or not
// at all. Options-only UPDATEs do not set the column and are not writers.
var datasetStateWriters = map[string]astcensus.Row{
	astcensus.Key("internal/api/integrationsadmin/routes.go", "handlers.applyDataset", datasetSetKind): {
		Count: 2, Why: "the integration dataset endpoint: one row created or switched",
	},
	astcensus.Key("internal/api/syncadmin/createwrite_tx.go", "createPlannerManagedConfig", datasetSetKind): {
		Count: 1, Why: "the config create: the rows of the new integration's selected targets",
	},
	astcensus.Key("internal/api/syncadmin/createwrite_tx.go", "repairPagerDutyDatasets", datasetSetKind): {
		Count: 3, Why: "the config create for PagerDuty: the operational set on, every other row off",
	},
	astcensus.Key("internal/api/syncadmin/dataset_selection.go", "applySelectionChange", datasetSetKind): {
		Count: 2, Why: "the config save: the rows of the targets the user checked or unchecked",
	},
	astcensus.Key("internal/fixturescli/fixturescli.go", "Seed", datasetSetKind): {
		Count: 1, Why: "the fixtures verb: an enabled row for the synthetic dataset when missing",
	},
	astcensus.Key("internal/scheduler/sync/materializer.go", "applyDomainPlanMutations", datasetSetKind): {
		Count: 3, Why: "plan time: the automatic security row (insert only) and the PagerDuty repair",
	},
}

var datasetStateWrite = regexp.MustCompile(`(?is)\binsert\s+into\s+(public\.)?integration_datasets\b|\bupdate\s+(public\.)?integration_datasets\s+set\b[^;]*\bis_enabled\b`)

// datasetWriterRule counts the string literals under internal and cmd (no
// _test.go file) that match datasetStateWrite, and, as a second kind that no
// row may name, the literals that do not set both provenance columns.
var datasetWriterRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 100,
	Match:    matchDatasetStateWrite,
}

func stringLiteral(stack []ast.Node) (string, bool) {
	literal, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return "", false
	}
	text, err := strconv.Unquote(literal.Value)
	return text, err == nil
}

func matchDatasetStateWrite(_ *ast.File, stack []ast.Node) []string {
	text, ok := stringLiteral(stack)
	if !ok || !datasetStateWrite.MatchString(text) {
		return nil
	}
	if !strings.Contains(text, "state_changed_at") || !strings.Contains(text, "state_changed_by") {
		return []string{datasetSetKind, datasetUnstampedKind}
	}
	return []string{datasetSetKind}
}

// TestEveryWriterOfTheDatasetStateIsNamed is the writer census: the
// functions that can set integration_datasets.is_enabled are exactly the
// named list, and none holds a statement that leaves out a provenance
// column. A scan that read too few files fails: it measured nothing.
func TestEveryWriterOfTheDatasetStateIsNamed(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, datasetWriterRule, datasetStateWriters)
}

// plantProblems writes files (repo-relative path -> source) in a temp tree,
// scans it with rule and returns the problems against rows.
func plantProblems(t *testing.T, rule astcensus.Rule, rows map[string]astcensus.Row, files map[string]string) []string {
	t.Helper()
	root := t.TempDir()
	for _, dir := range rule.Dirs {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for rel, source := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, rows)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

// wantExactly fails unless problems are exactly the wanted lines.
func wantExactly(t *testing.T, problems []string, want ...string) {
	t.Helper()
	sort.Strings(want)
	if !reflect.DeepEqual(problems, want) {
		t.Fatalf("problems:\n got  %q\n want %q", problems, want)
	}
}

func TestDatasetWriterCensusNamesAPlantedWriter(t *testing.T) {
	stamped := "package x\n\nfunc Planted() string {\n\treturn \"UPDATE integration_datasets SET is_enabled=$1, state_changed_at=now(), state_changed_by=$2\"\n}\n"
	unstamped := "package x\n\nfunc Planted() string {\n\treturn \"UPDATE integration_datasets SET is_enabled=$1, state_changed_by=$2\"\n}\n"
	unstampedBy := "package x\n\nfunc Planted() string {\n\treturn \"UPDATE integration_datasets SET is_enabled=$1, state_changed_at=now()\"\n}\n"
	t.Run("stamped", func(t *testing.T) {
		problems := plantProblems(t, datasetWriterRule, nil, map[string]string{"internal/x/x.go": stamped})
		wantExactly(t, problems, astcensus.Key("internal/x/x.go", "Planted", datasetSetKind)+": found 1, no row")
	})
	t.Run("unstamped", func(t *testing.T) {
		problems := plantProblems(t, datasetWriterRule, nil, map[string]string{"internal/x/x.go": unstamped})
		wantExactly(t, problems,
			astcensus.Key("internal/x/x.go", "Planted", datasetSetKind)+": found 1, no row",
			astcensus.Key("internal/x/x.go", "Planted", datasetUnstampedKind)+": found 1, no row")
	})
	t.Run("no state_changed_by", func(t *testing.T) {
		problems := plantProblems(t, datasetWriterRule, nil, map[string]string{"internal/x/x.go": unstampedBy})
		wantExactly(t, problems,
			astcensus.Key("internal/x/x.go", "Planted", datasetSetKind)+": found 1, no row",
			astcensus.Key("internal/x/x.go", "Planted", datasetUnstampedKind)+": found 1, no row")
	})
}

// TestDatasetStateWritePatternMatchesTheStatementsItMustFind keeps the scan
// honest: the pattern finds each statement shape in use and ignores an
// options-only UPDATE and a read.
func TestDatasetStateWritePatternMatchesTheStatementsItMustFind(t *testing.T) {
	for text, want := range map[string]bool{
		"INSERT INTO integration_datasets (id, org_id) VALUES ($1, $2)":                               true,
		"\nINSERT INTO public.integration_datasets (id,org_id,integration_id,dataset_key,is_enabled)": true,
		"UPDATE integration_datasets SET is_enabled = false\nWHERE org_id = $1":                       true,
		"UPDATE public.integration_datasets SET is_enabled=$2 WHERE id=$1 RETURNING ":                 true,
		"UPDATE integration_datasets SET is_enabled = true, options = $2::json WHERE id = $1":         true,
		"UPDATE integration_datasets SET options = $2::json WHERE id = $1":                            false,
		"SELECT dataset_key FROM integration_datasets WHERE is_enabled IS true":                       false,
		"UPDATE integration_sources SET is_enabled = false WHERE id = $1":                             false,
		"DELETE FROM integration_datasets WHERE integration_id = $1":                                  false,
	} {
		if got := datasetStateWrite.MatchString(text); got != want {
			t.Errorf("%q: match %v, want %v", text, got, want)
		}
	}
}
