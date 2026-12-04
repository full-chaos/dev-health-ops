package reviewedges

import (
	"strings"
	"testing"
)

// CHAOS-7987: a reviewer or author the provider flags as a bot on that repository (the raw review and pull request rows'
// actor type) is excluded at read time, beside the "[bot]" suffix rule, under the caller's org only.
func TestExclusion_ProviderFlaggedBotsAreReadFromTheRawRowsOfTheOrg(t *testing.T) {
	f := norm(ExcludedIdentitiesFragment)
	for _, want := range []string{
		"AND (repo_id, reviewer) NOT IN ( SELECT repo_id, reviewer FROM git_pull_request_reviews WHERE org_id = {org_id:String} AND reviewer_type = 'bot' )",
		"AND (repo_id, author) NOT IN ( SELECT repo_id, assumeNotNull(author_name) FROM git_pull_requests WHERE org_id = {org_id:String} AND author_type = 'bot' AND author_name IS NOT NULL )",
	} {
		if !strings.Contains(f, norm(want)) {
			t.Errorf("fragment lacks %q: %s", norm(want), f)
		}
	}
}
