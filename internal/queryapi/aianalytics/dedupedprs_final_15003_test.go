package aianalytics

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-go/clickhouse"
)

// dedupedPRs reads git_pull_requests FINAL, and every WHERE term next to that FINAL is on a sort-key column of
// ReplacingMergeTree ORDER BY (org_id, repo_id, number): a filter on another column would drop a version before the
// replace and serve an older one. The candidate subselect (event window on merged_at / created_at) is a separate raw
// read that only builds a key set. CHAOS-15003.
func TestDedupedPRsReadsFinalOnKeyColumnsOnly(t *testing.T) {
	keyTerms := []string{"pr.repo_id =", "toString(pr.repo_id) IN", "pr.org_id =", "(pr.repo_id, pr.number)"}
	for name, args := range map[string]struct {
		repo   string
		repos  []string
		useIDs bool
	}{
		"no scope":   {},
		"one repo":   {repo: "r"},
		"repo list":  {repos: []string{"r"}, useIDs: true},
		"both scope": {repo: "r", repos: []string{"r"}, useIDs: true},
	} {
		t.Run(name, func(t *testing.T) {
			var bindings []clickhouse.Binding
			st := dedupedPRs(&bindings, args.repo, args.repos, args.useIDs)
			if strings.Count(st, "FROM git_pull_requests AS pr FINAL") != 1 {
				t.Fatalf("want exactly one FINAL read of git_pull_requests:\n%s", st)
			}
			if strings.Contains(st, "argMax") || strings.Contains(st, "GROUP BY") {
				t.Errorf("the read must serve whole rows, not per-column aggregates:\n%s", st)
			}
			after := st[strings.Index(st, "FINAL")+len("FINAL"):]
			end := strings.Index(after, "IN (\n")
			if end < 0 {
				t.Fatalf("no candidate key subselect:\n%s", st)
			}
			for _, line := range strings.Split(after[:end], "\n") {
				term := strings.TrimPrefix(strings.TrimSpace(line), "AND ")
				if term == "" || term == "WHERE 1 = 1" {
					continue
				}
				ok := false
				for _, k := range keyTerms {
					ok = ok || strings.HasPrefix(term, k)
				}
				if !ok {
					t.Errorf("WHERE term %q next to FINAL is not on a sort-key column:\n%s", term, st)
				}
			}
			if !strings.Contains(after[end:], "FROM git_pull_requests AS pr\n") {
				t.Errorf("the candidate subselect must stay a raw key-set read:\n%s", st)
			}
		})
	}
}
