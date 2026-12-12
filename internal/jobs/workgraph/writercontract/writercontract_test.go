package writercontract

import (
	"fmt"
	"go/ast"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/edges"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/issuecommitedges"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/issuepredges"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/issueprlinks"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/prcommit"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// acr's work_graph.v1 read (CHAOS-10730) keeps a pr-sourced edge only when its
// repo_id equals the repository in source_id ('<repo>#pr<n>'); commit-sourced
// edges are '<repo>@<sha>'. A writer that stamps the TARGET's repo_id breaks it.
var (
	repoA = uuid.MustParse("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	repoB = uuid.MustParse("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
	now   = time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
)

func assertSourceRepo(t *testing.T, rows []edges.Row, source uuid.UUID, wantRows int) {
	t.Helper()
	if len(rows) != wantRows {
		t.Fatalf("derived %d edge(s), want %d (a vacuous fixture proves nothing)", len(rows), wantRows)
	}
	for _, row := range rows {
		var prefix string
		switch row.SourceType {
		case edges.NodeTypePR:
			prefix = source.String() + "#pr"
		case edges.NodeTypeCommit:
			prefix = source.String() + "@"
		default:
			t.Fatalf("edge %s has source_type %q, fixture expects pr or commit", row.EdgeID, row.SourceType)
		}
		if !strings.HasPrefix(row.SourceID, prefix) {
			t.Errorf("edge %s: source_id %q lacks prefix %q", row.EdgeID, row.SourceID, prefix)
		}
		if row.RepoID == nil {
			t.Errorf("edge %s (%s): repo_id is nil, want %s", row.EdgeID, row.SourceID, source)
			continue
		}
		if *row.RepoID != source {
			t.Errorf("edge %s (%s): repo_id %s, want the source repo %s", row.EdgeID, row.SourceID, *row.RepoID, source)
		}
	}
}

func TestIssuePRFastPathRepoIDIsSourceRepo(t *testing.T) {
	rows := issuepredges.DeriveFastPathEdges([]issuepredges.FastPathRow{
		{RepoID: repoA, WorkItemID: "jira:ABC-1", PRNumber: 5, Confidence: 0.9, PRCreatedAt: now},
	}, now)
	assertSourceRepo(t, rows, repoA, 1)
}

func TestIssuePRTextParseRepoIDIsSourceRepo(t *testing.T) {
	result := issuepredges.DeriveTextParseEdges(
		[]issuepredges.PullRequestRow{
			{RepoID: repoA, Number: 5, Title: "Fixes ABC-1", CreatedAt: now},
			{RepoID: repoA, Number: 6, Body: "Closes ownerB/repoB#7", CreatedAt: now},
		},
		[]issuepredges.WorkItemRow{
			{RepoID: repoB, WorkItemID: "jira:ABC-1", Provider: "jira"},
			{RepoID: repoB, WorkItemID: "gh:ownerB/repoB#7", Provider: "github", CurrentPath: "ownerB/repoB"},
		},
		issueprlinks.NativeLinks{}, now)
	assertSourceRepo(t, result.Edges, repoA, 2)
}

func TestIssuePRHeuristicRepoIDIsSourceRepo(t *testing.T) {
	result := issuepredges.DeriveHeuristicEdges(issuepredges.HeuristicInputs{
		WorkItems:           []issuepredges.HeuristicWorkItemRow{{RepoID: repoA, WorkItemID: "jira:ABC-2", UpdatedAt: now}},
		PullRequests:        []issuepredges.HeuristicPullRequestRow{{RepoID: repoA, Number: 9, CreatedAt: now}},
		HeuristicDaysWindow: 7,
		HeuristicConfidence: 0.5,
	}, now)
	assertSourceRepo(t, result.Edges, repoA, 1)
}

func TestPRCommitFastPathRepoIDIsSourceRepo(t *testing.T) {
	rows := prcommit.BuildFastPathEdges("org", []prcommit.FastPathRow{
		{RepoID: repoA, PRNumber: 5, CommitHash: "deadbeef", Confidence: 0.9, AuthorWhen: now},
	}, now)
	assertSourceRepo(t, rows, repoA, 1)
}

func TestIssueCommitEdgesRepoIDIsSourceRepo(t *testing.T) {
	result := issuecommitedges.Derive(issuecommitedges.Inputs{
		Commits:   []issuecommitedges.CommitRow{{RepoID: repoA, Hash: "cafe01", Message: "Fixes ABC-1", AuthorWhen: now}},
		WorkItems: []issuecommitedges.WorkItemRow{{RepoID: repoB, WorkItemID: "jira:ABC-1", Provider: "jira"}},
	}, now)
	assertSourceRepo(t, result.Edges, repoA, 1)
}

// Census guard: operational, flag-guard and issue-issue writers are not
// pr/commit-sourced by census. Every composite literal setting a pr/commit
// SourceType must be a row of a covered deriver or a pinned non-writer. A
// SourceType taken from a variable is out of scope.
const setsPRorCommitKind = "sets a pr/commit SourceType"

var writerRule = astcensus.Rule{
	Dirs:         []string{"internal"},
	KeepTestdata: true,
	MinFiles:     1000,
	Match:        matchPRorCommitSourceType,
}

func matchPRorCommitSourceType(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.CompositeLit)
	if !ok {
		return nil
	}
	var kinds []string
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "SourceType" && isPRorCommit(kv.Value) {
			kinds = append(kinds, setsPRorCommitKind)
		}
	}
	return kinds
}

// coveredWriters are the deriver files the repo_id contract cells above run.
var coveredWriters = map[string]astcensus.Row{
	astcensus.Key("internal/jobs/workgraph/issuecommitedges/issuecommitedges.go", "appendEdge", setsPRorCommitKind): {
		Count: 1, Why: "covered by TestIssueCommitEdgesRepoIDIsSourceRepo",
	},
	astcensus.Key("internal/jobs/workgraph/issuepredges/heuristic.go", "DeriveHeuristicEdges", setsPRorCommitKind): {
		Count: 1, Why: "covered by TestIssuePRHeuristicRepoIDIsSourceRepo",
	},
	astcensus.Key("internal/jobs/workgraph/issuepredges/issuepredges.go", "DeriveFastPathEdges", setsPRorCommitKind): {
		Count: 1, Why: "covered by TestIssuePRFastPathRepoIDIsSourceRepo",
	},
	astcensus.Key("internal/jobs/workgraph/issuepredges/issuepredges.go", "DeriveTextParseEdges", setsPRorCommitKind): {
		Count: 1, Why: "covered by TestIssuePRTextParseRepoIDIsSourceRepo",
	},
	astcensus.Key("internal/jobs/workgraph/prcommit/fastpath.go", "BuildFastPathEdges", setsPRorCommitKind): {
		Count: 1, Why: "covered by TestPRCommitFastPathRepoIDIsSourceRepo",
	},
}

// notWriters are files that set a pr/commit SourceType without writing work_graph_edges.
var notWriters = map[string]astcensus.Row{
	astcensus.Key("internal/queryapi/investmentexplain/quotetitles.go", "Reader.quoteSourceTitles", setsPRorCommitKind): {
		Count: 1, Why: "read-side explain quote lookup key, not a work_graph_edges writer",
	},
}

func TestEveryPRAndCommitSourcedWriterIsCovered(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := mergeWriterRows(coveredWriters, notWriters)
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, writerRule, rows)
}

func mergeWriterRows(covered, not map[string]astcensus.Row) (map[string]astcensus.Row, error) {
	rows := map[string]astcensus.Row{}
	for key, row := range covered {
		rows[key] = row
	}
	for key, row := range not {
		if _, dup := rows[key]; dup {
			return nil, fmt.Errorf("%s is on both coveredWriters and notWriters: a row on both lists is replaced", key)
		}
		rows[key] = row
	}
	return rows, nil
}

func TestWriterRowListsRefuseAKeyOnBothLists(t *testing.T) {
	row := astcensus.Row{Count: 1, Why: "planted"}
	if _, err := mergeWriterRows(map[string]astcensus.Row{"planted.go F|k": row}, map[string]astcensus.Row{"planted.go F|k": row}); err == nil || !strings.Contains(err.Error(), "planted.go F|k") {
		t.Fatalf("error %v, want one naming the key on both lists", err)
	}
	rows, err := mergeWriterRows(map[string]astcensus.Row{"a.go F|k": row}, map[string]astcensus.Row{"b.go F|k": row})
	if err != nil || len(rows) != 2 {
		t.Fatalf("disjoint lists: %d rows, error %v, want 2 rows and no error", len(rows), err)
	}
}

func TestWriterCensusNamesAPlantedSourceType(t *testing.T) {
	root := t.TempDir()
	for rel, source := range map[string]string{
		"internal/x/x.go": "package x\n\nimport \"example.test/edges\"\n\nfunc Planted() edges.Row {\n\treturn edges.Row{SourceType: edges.NodeTypePR}\n}\n",
		"internal/y/y.go": "package y\n\nimport \"example.test/edges\"\n\nfunc FromVariable(kind string) edges.Row {\n\treturn edges.Row{SourceType: kind}\n}\n",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := writerRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := astcensus.Key("internal/x/x.go", "Planted", setsPRorCommitKind) + ": found 1, no row"
	if len(problems) != 1 || problems[0] != want {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func isPRorCommit(expr ast.Expr) bool {
	switch v := ast.Unparen(expr).(type) {
	case *ast.SelectorExpr:
		return v.Sel.Name == "NodeTypePR" || v.Sel.Name == "NodeTypeCommit"
	case *ast.Ident:
		return v.Name == "NodeTypePR" || v.Name == "NodeTypeCommit"
	case *ast.BasicLit:
		return v.Value == `"pr"` || v.Value == `"commit"`
	}
	return false
}

func TestWriterCensusSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  int
	}{
		{"plain control", "edges.NodeTypePR", 1},
		{"parenthesized selector", "(edges.NodeTypePR)", 1},
		{"doubly parenthesized selector", "((edges.NodeTypeCommit))", 1},
		{"parenthesized literal", "(\"pr\")", 1},
		{"parenthesized variable control", "(kind)", 0},
		{"parenthesized other type control", "(edges.NodeTypeIssue)", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "internal", "x", "x.go")
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			source := "package x\n\nimport \"example.test/edges\"\n\nfunc Planted(kind string) edges.Row {\n\treturn edges.Row{SourceType: " + tc.value + "}\n}\n"
			if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := writerRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := astcensus.Key("internal/x/x.go", "Planted", setsPRorCommitKind) + ": found 1, no row"
			if len(problems) != tc.want || (tc.want == 1 && problems[0] != want) {
				t.Fatalf("problems %q, want %d naming %q", problems, tc.want, want)
			}
		})
	}
}
