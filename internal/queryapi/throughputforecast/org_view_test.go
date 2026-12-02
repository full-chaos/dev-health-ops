package throughputforecast

import (
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-go/clickhouse"
)

// CHAOS-8863: the work item reads of no team take the org view; estimate_coverage_metrics_daily has no view column and
// keeps scopeFilter. A team set reads the team-set view (CHAOS-10665): its filter holds no view predicate and no team_id
// clause, which are the source's own.
func TestWorkItemScopeFilterTakesTheOrgViewAndScopeFilterDoesNot(t *testing.T) {
	const want = "(work_item_metrics_daily.row_view IN ('', 'org'))"
	has := func(conditions []string) bool {
		for _, condition := range conditions {
			if condition == want {
				return true
			}
		}
		return false
	}
	if org, _ := workItemScopeFilter("org", nil, nil); !has(org) {
		t.Errorf("workItemScopeFilter of no team lacks the org view predicate: %v", org)
	}
	workItem, bindings := workItemScopeFilter("org", []string{"t1", "t2"}, nil)
	if has(workItem) || slices.Contains(workItem, teamSetCondition) {
		t.Errorf("workItemScopeFilter of a team set holds the org view predicate or a team_id clause: %v", workItem)
	}
	if !slices.ContainsFunc(bindings, func(binding clickhouse.Binding) bool { return binding.Name == "team_ids" }) {
		t.Errorf("workItemScopeFilter of a team set binds no team_ids: %v", bindings)
	}
	if source := workItemSource([]string{"t1", "t2"}, "org_id = {org_id:String}", false); !strings.Contains(source, "team_set_form") {
		t.Errorf("workItemSource of a team set is not the team-set view: %s", source)
	}
	// One team reads the team view (CHAOS-14376): no view predicate in the filter, the served team view as the source.
	if oneTeam, _ := workItemScopeFilter("org", []string{"t1"}, nil); has(oneTeam) {
		t.Errorf("workItemScopeFilter of one team holds the org view predicate: %v", oneTeam)
	}
	plain, _ := scopeFilter("org", []string{"t1"}, nil)
	if has(plain) {
		t.Errorf("scopeFilter (estimate coverage) holds a view predicate: %v", plain)
	}
}
