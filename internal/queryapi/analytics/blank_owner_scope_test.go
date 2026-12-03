package analytics

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

// CHAOS-14660: a team scope of only blank ids owns nothing; the owner join of a TestOps team series never widens to every owning team.
func TestNewTestopsOwnerBlankOnlyTeamScopeJoinsNothing(t *testing.T) {
	measure := MeasureTestPassRate
	for _, ids := range [][]string{{""}, {"", " "}} {
		filters := &model.FilterInput{Scope: &model.ScopeFilterInput{Level: model.ScopeLevelInputTeam, Ids: ids}}
		owner := newTestopsOwner("org-1", measure, []Dimension{DimensionTeam}, false, filters)
		if !owner.active() || !strings.Contains(owner.join, teamscope.NoMatchCondition) || strings.Contains(owner.join, "o.team_id IN") {
			t.Errorf("ids %q: owner join does not narrow to nothing:\n%s", ids, owner.join)
		}
	}
}
