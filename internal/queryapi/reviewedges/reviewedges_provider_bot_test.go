package reviewedges

import (
	"regexp"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// CHAOS-7987: a reviewer or author the provider flags as a bot on that repository (the raw review and pull request rows'
// actor type) is excluded at read time, beside the "[bot]" suffix rule, under the caller's org only. Each flagged row
// gives the identity forms the daily job writes (compute.go NormalizeGitIdentity: the stripped email, else the stripped
// name; a reviewer is the stripped name) and the plain stored login. An empty key and the daily placeholder "unknown"
// are never bot keys.
func TestExclusion_ProviderFlaggedBotsAreReadFromTheRawRowsOfTheOrg(t *testing.T) {
	pattern := botKeyStripPattern(t)
	f := norm(strings.ReplaceAll(ExcludedIdentitiesFragment, pattern, "P"))
	for _, want := range []string{
		"AND (repo_id, reviewer) NOT IN ( SELECT repo_id, bot_key FROM git_pull_request_reviews " +
			"ARRAY JOIN [replaceRegexpAll(reviewer, 'P', ''), reviewer] AS bot_key " +
			"WHERE org_id = {org_id:String} AND reviewer_type = 'bot' AND bot_key != '' AND bot_key != 'unknown' )",
		"AND (repo_id, author) NOT IN ( SELECT repo_id, bot_key FROM git_pull_requests " +
			"ARRAY JOIN [if(replaceRegexpAll(ifNull(author_email, ''), 'P', '') != '', replaceRegexpAll(ifNull(author_email, ''), 'P', ''), " +
			"replaceRegexpAll(ifNull(author_name, ''), 'P', '')), ifNull(author_name, '')] AS bot_key " +
			"WHERE org_id = {org_id:String} AND author_type = 'bot' AND bot_key != '' AND bot_key != 'unknown' )",
	} {
		if !strings.Contains(f, norm(want)) {
			t.Errorf("fragment lacks %q: %s", norm(want), f)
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
	if calls, uses := strings.Count(ExcludedIdentitiesFragment, "replaceRegexpAll("), strings.Count(ExcludedIdentitiesFragment, ", '"+pattern+tail); calls != 4 || uses != 4 {
		t.Fatalf("want 4 strips (reviewer, author email twice, author name), all with the one pattern: %d calls, %d with the pattern", calls, uses)
	}
	return pattern
}
