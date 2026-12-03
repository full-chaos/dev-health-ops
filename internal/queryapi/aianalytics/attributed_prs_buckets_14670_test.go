package aianalytics

import (
	"context"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// bucketPRClient serves three pull requests of three kinds and keeps the rows
// whose kind is in the bound kinds, as the statement's kind predicate does.
type bucketPRClient struct{ kindsBound bool }

func (c *bucketPRClient) Query(_ context.Context, st string, b []clickhouse.Binding) (clickhouse.RowScanner, error) {
	if !strings.Contains(st, "repo_id_str, number, kind, work_type") {
		return &scriptedRows{}, nil
	}
	var kinds []string
	for _, bd := range b {
		if bd.Name == "kinds" {
			kinds, _ = bd.Value.([]string)
			c.kindsBound = true
		}
	}
	var rows [][]any
	for i, k := range []string{"ai_assisted", "agent_created", "ai_review"} {
		keep := len(kinds) == 0
		for _, want := range kinds {
			keep = keep || want == k
		}
		if keep {
			rows = append(rows, []any{"aaaaaaaa-0000-0000-0000-000000000001", uint32(i + 1), k, "pull_request", nil, nil})
		}
	}
	return &scriptedRows{rows: rows}, nil
}

func TestAttributedPrsScopeBucketsNarrowTheRows14670(t *testing.T) {
	dr := model.AIDateRangeInput{StartDate: day("2026-08-01"), EndDate: day("2026-08-03")}
	kindsOf := func(scope *model.AIScopeInput) ([]string, bool) {
		client := &bucketPRClient{}
		got, err := AttributedPrs(context.Background(), client, "org-1", dr, scope, 50, 0)
		if err != nil {
			t.Fatal(err)
		}
		var kinds []string
		for _, r := range got.Rows {
			kinds = append(kinds, *r.Kind)
		}
		return kinds, client.kindsBound
	}
	if kinds, bound := kindsOf(nil); len(kinds) != 3 || bound {
		t.Fatalf("no scope: kinds %v, kinds bound %v, want 3 rows and no kinds binding", kinds, bound)
	}
	scope := &model.AIScopeInput{Buckets: []model.AIAttributionBucketInput{model.AIAttributionBucketInputAgentCreated}}
	if kinds, _ := kindsOf(scope); len(kinds) != 1 || kinds[0] != "agent_created" {
		t.Fatalf("scope.buckets [AGENT_CREATED]: kinds %v, want [agent_created]", kinds)
	}
}
