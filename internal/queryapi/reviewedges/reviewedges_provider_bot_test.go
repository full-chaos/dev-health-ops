package reviewedges

import (
	"regexp"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// CHAOS-7987: a reviewer or author the provider flags as a bot on that repository (the review and pull request rows'
// actor type) is excluded at read time, beside the "[bot]" suffix rule, under the caller's org only. Each flagged row
// gives the identity forms the daily job writes (compute.go NormalizeGitIdentity: the stripped email, else the stripped
// name; a reviewer is the stripped name) and the plain stored login. An empty key and the daily placeholder "unknown"
// are never bot keys. CHAOS-15180: both ends are tested against one set of both roles, the flag is read from the
// winning version (last_synced) of each stored row with any bot version, and a pull request author also keys its
// stripped name.
func TestExclusion_ProviderFlaggedBotsAreReadFromTheWinningRowsOfTheOrg(t *testing.T) {
	pattern := botKeyStripPattern(t)
	f := norm(strings.ReplaceAll(ExcludedIdentitiesFragment, pattern, "P"))
	set := "SELECT repo_id, bot_key FROM ( SELECT repo_id, tupleElement(winning, 2) AS reviewer FROM ( " +
		"SELECT repo_id, argMax(tuple(reviewer_type, reviewer), last_synced) AS winning FROM git_pull_request_reviews " +
		"WHERE org_id = {org_id:String} AND (repo_id, number, review_id) IN ( SELECT repo_id, number, review_id FROM git_pull_request_reviews " +
		"WHERE org_id = {org_id:String} AND reviewer_type = 'bot' ) GROUP BY repo_id, number, review_id HAVING tupleElement(winning, 1) = 'bot' ) ) " +
		"ARRAY JOIN [replaceRegexpAll(reviewer, 'P', ''), reviewer] AS bot_key " +
		"WHERE bot_key != '' AND bot_key != 'unknown' " +
		"UNION ALL " +
		"SELECT repo_id, bot_key FROM ( SELECT repo_id, tupleElement(winning, 2) AS author_name, tupleElement(winning, 3) AS author_email FROM ( " +
		"SELECT repo_id, argMax(tuple(author_type, author_name, author_email), last_synced) AS winning FROM git_pull_requests " +
		"WHERE org_id = {org_id:String} AND (repo_id, number) IN ( SELECT repo_id, number FROM git_pull_requests " +
		"WHERE org_id = {org_id:String} AND author_type = 'bot' ) GROUP BY repo_id, number HAVING tupleElement(winning, 1) = 'bot' ) ) " +
		"ARRAY JOIN [if(replaceRegexpAll(ifNull(author_email, ''), 'P', '') != '', replaceRegexpAll(ifNull(author_email, ''), 'P', ''), " +
		"replaceRegexpAll(ifNull(author_name, ''), 'P', '')), ifNull(author_name, ''), replaceRegexpAll(ifNull(author_name, ''), 'P', '')] AS bot_key " +
		"WHERE bot_key != '' AND bot_key != 'unknown'"
	for _, want := range []string{
		"AND (repo_id, reviewer) NOT IN ( " + set + " )",
		"AND (repo_id, author) NOT IN ( " + set + " )",
	} {
		if !strings.Contains(f, want) {
			t.Errorf("fragment lacks %q: %s", want, f)
		}
	}
}

// The bot key strip is pythonparity.Strip (Python str.strip, U+001C..U+001F included), the strip NormalizeGitIdentity
// applies when the daily job writes the edge. ClickHouse trimBoth trims only ' '. Checked over every rune.
func TestExclusion_BotKeyStripIsPythonStrip(t *testing.T) {
	re := regexp.MustCompile(strings.ReplaceAll(botKeyStripPattern(t), "\\\\", "\\"))
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		s := string(r)
		inputs := []string{s + "a" + s}
		if pythonparity.IsSpace(r) {
			inputs = append(inputs, s+s, "a"+s+"b")
		}
		for _, in := range inputs {
			if got, want := re.ReplaceAllString(in, ""), pythonparity.Strip(in); got != want {
				t.Fatalf("strip(%q) = %q, want %q (pythonparity.Strip)", in, got, want)
			}
		}
	}
}

func botKeyStripPattern(t *testing.T) string {
	t.Helper()
	const head, tail = "replaceRegexpAll(reviewer, '", "', '')"
	start := strings.Index(ExcludedIdentitiesFragment, head)
	if start < 0 {
		t.Fatalf("the fragment strips no bot key: %s", ExcludedIdentitiesFragment)
	}
	rest := ExcludedIdentitiesFragment[start+len(head):]
	end := strings.Index(rest, tail)
	if end <= 0 {
		t.Fatalf("no strip pattern after %q", head)
	}
	pattern := rest[:end]
	if calls, uses := strings.Count(ExcludedIdentitiesFragment, "replaceRegexpAll("), strings.Count(ExcludedIdentitiesFragment, ", '"+pattern+tail); calls != 10 || uses != 10 {
		t.Fatalf("want 10 strips (the one set at both ends: reviewer, author email twice, author name twice), all with the one pattern: %d calls, %d with the pattern", calls, uses)
	}
	return pattern
}
