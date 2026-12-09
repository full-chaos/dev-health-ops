package reviewedges

import (
	"strings"
	"testing"
)

// CHAOS-15180: a login the provider flags as a bot in one role is a bot in both roles. The fragment tests the reviewer
// and the author against ONE org-scoped (repo_id, bot_key) set of both sources, read from the winning version of each
// stored row; a flagged pull request author also keys its stripped name. The page and its total come from one
// statement. Each cell has a control (green before and after the fix) and a defect part (red before the fix).

// botSetOf is the subquery the fragment tests (repo_id, column) against, whitespace collapsed and the strip pattern
// written P.
func botSetOf(t *testing.T, column string) string {
	t.Helper()
	f := norm(strings.ReplaceAll(ExcludedIdentitiesFragment, pythonStripPattern, "P"))
	head := "AND (repo_id, " + column + ") NOT IN ("
	start := strings.Index(f, head)
	if start < 0 {
		t.Fatalf("the fragment tests no %s against a bot set: %s", column, f)
	}
	rest := f[start+len(head):]
	depth := 1
	for i, r := range rest {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return strings.TrimSpace(rest[:i])
			}
		}
	}
	t.Fatalf("the %s bot set is not closed: %s", column, f)
	return ""
}

// pullRequestBotKeys is the list of keys a flagged pull request row gives: the top-level elements of the first
// ARRAY JOIN array after the pull request source in the author's bot set.
func pullRequestBotKeys(t *testing.T) []string {
	t.Helper()
	set := botSetOf(t, "author")
	from := strings.Index(set, "FROM git_pull_requests")
	if from < 0 {
		t.Fatalf("the author bot set reads no pull request: %s", set)
	}
	const head = "ARRAY JOIN ["
	at := strings.Index(set[from:], head)
	if at < 0 {
		t.Fatalf("no key array after the pull request source: %s", set)
	}
	rest := set[from+at+len(head):]
	var keys []string
	depth, begin := 0, 0
	for i, r := range rest {
		switch r {
		case '(', '[':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				keys = append(keys, strings.TrimSpace(rest[begin:i]))
				begin = i + 1
			}
		case ']':
			if depth == 0 {
				return append(keys, strings.TrimSpace(rest[begin:i]))
			}
			depth--
		}
	}
	t.Fatalf("the pull request key array is not closed: %s", set)
	return nil
}

func stripP(expr string) string { return "replaceRegexpAll(" + expr + ", 'P', '')" }

func TestBotSet_BothEndsTestOneSetOfBothRoles(t *testing.T) {
	reviewerSet, authorSet := botSetOf(t, "reviewer"), botSetOf(t, "author")
	t.Run("control: the reviewer end reads the review flags and the author end the pull request flags", func(t *testing.T) {
		if !strings.Contains(reviewerSet, "FROM git_pull_request_reviews") || !strings.Contains(reviewerSet, "reviewer_type") {
			t.Errorf("the reviewer set does not read the review flag: %s", reviewerSet)
		}
		if !strings.Contains(authorSet, "FROM git_pull_requests") || !strings.Contains(authorSet, "author_type") {
			t.Errorf("the author set does not read the pull request flag: %s", authorSet)
		}
	})
	t.Run("defect: both ends test one set that reads both roles", func(t *testing.T) {
		if reviewerSet != authorSet {
			t.Errorf("the reviewer and the author are tested against two sets:\n reviewer: %s\n author:   %s", reviewerSet, authorSet)
		}
		for end, set := range map[string]string{"reviewer": reviewerSet, "author": authorSet} {
			if !strings.Contains(set, "FROM git_pull_request_reviews") || !strings.Contains(set, "FROM git_pull_requests") {
				t.Errorf("the %s set must read the review flag and the pull request flag: %s", end, set)
			}
		}
	})
}

func TestBotSet_TestsTheWinningVersionOfEachStoredRow(t *testing.T) {
	reviewerSet, authorSet := botSetOf(t, "reviewer"), botSetOf(t, "author")
	set := reviewerSet + " " + authorSet
	t.Run("control: every flag source is read under the caller's org", func(t *testing.T) {
		for end, s := range map[string]string{"reviewer": reviewerSet, "author": authorSet} {
			if !strings.Contains(s, "org_id = {org_id:String}") {
				t.Errorf("the %s set is not scoped to the caller's org: %s", end, s)
			}
		}
	})
	t.Run("defect: the bot test reads the winning version per stored row identity", func(t *testing.T) {
		for _, want := range []string{
			"argMax(tuple(reviewer_type, reviewer), last_synced)",
			"GROUP BY repo_id, number, review_id HAVING tupleElement(winning, 1) = 'bot'",
			"argMax(tuple(author_type, author_name, author_email), last_synced)",
			"GROUP BY repo_id, number HAVING tupleElement(winning, 1) = 'bot'",
		} {
			if !strings.Contains(set, want) {
				t.Errorf("the bot set lacks %q: %s", want, set)
			}
		}
		rest := set
		for _, prefilter := range botKeyPrefilters {
			rest = strings.ReplaceAll(rest, prefilter, "")
		}
		for _, raw := range []string{"reviewer_type = 'bot'", "author_type = 'bot'"} {
			if strings.Contains(rest, raw) {
				t.Errorf("the bot set tests the flag on raw rows outside the key prefilter (%q): an old bot version under a newer user version still cuts: %s", raw, set)
			}
		}
	})
}

func TestBotSet_AFlaggedPullRequestAuthorKeysItsStrippedName(t *testing.T) {
	keys := pullRequestBotKeys(t)
	has := func(key string) bool {
		for _, k := range keys {
			if k == key {
				return true
			}
		}
		return false
	}
	name, email := "ifNull(author_name, '')", "ifNull(author_email, '')"
	t.Run("control: the stripped email else the stripped name, and the plain name", func(t *testing.T) {
		for _, want := range []string{"if(" + stripP(email) + " != '', " + stripP(email) + ", " + stripP(name) + ")", name} {
			if !has(want) {
				t.Errorf("the pull request keys %q lack %q", keys, want)
			}
		}
	})
	t.Run("defect: the stripped name is a key of its own", func(t *testing.T) {
		if !has(stripP(name)) {
			t.Errorf("the pull request keys %q lack the stripped name %q: a flagged author with an email is not cut where its name is the key", keys, stripP(name))
		}
	})
}

func TestTotalCount_PageAndTotalComeFromOneStatement(t *testing.T) {
	total := uint64(1820)
	client := &fakeClient{response: &fakeRowScanner{rows: rowsFor(3)}, total: &total}
	gotTotal, truncated, returned := resolveWith(t, client, Scope{}, 3)
	t.Run("control: the page and its total come back", func(t *testing.T) {
		if gotTotal != 1820 || returned != 3 || !truncated {
			t.Errorf("total=%d truncated=%v returned=%d, want 1820/true/3", gotTotal, truncated, returned)
		}
	})
	t.Run("defect: one read of review_edges_daily gives both", func(t *testing.T) {
		if client.edgeReads != 1 {
			t.Errorf("review_edges_daily read %d times, want once: two reads can see two states of the table", client.edgeReads)
		}
	})
}

// botKeyPrefilters are the semi-join prefilters of the two bot set sources, whitespace collapsed: the only raw-row flag
// test, which picks the stored keys with any 'bot' version. The cut is decided on the winning version of those keys.
var botKeyPrefilters = []string{
	"AND (repo_id, number, review_id) IN ( SELECT repo_id, number, review_id FROM git_pull_request_reviews WHERE org_id = {org_id:String} AND reviewer_type = 'bot' )",
	"AND (repo_id, number) IN ( SELECT repo_id, number FROM git_pull_requests WHERE org_id = {org_id:String} AND author_type = 'bot' )",
}

func TestBotSet_ThePrefilterBoundsTheAggregateToKeysWithABotVersion(t *testing.T) {
	set := botSetOf(t, "reviewer")
	t.Run("control: each aggregate is read under the caller's org", func(t *testing.T) {
		for _, from := range []string{"FROM git_pull_request_reviews WHERE org_id = {org_id:String}", "FROM git_pull_requests WHERE org_id = {org_id:String}"} {
			if !strings.Contains(set, from) {
				t.Errorf("the bot set lacks %q: %s", from, set)
			}
		}
	})
	t.Run("defect: each aggregate reads only the keys with a bot version, never the whole org", func(t *testing.T) {
		for _, want := range []string{
			"FROM git_pull_request_reviews WHERE org_id = {org_id:String} " + botKeyPrefilters[0] + " GROUP BY repo_id, number, review_id HAVING",
			"FROM git_pull_requests WHERE org_id = {org_id:String} " + botKeyPrefilters[1] + " GROUP BY repo_id, number HAVING",
		} {
			if !strings.Contains(set, want) {
				t.Errorf("the bot set lacks the prefiltered aggregate %q: %s", want, set)
			}
		}
		if got := strings.Count(set, "argMax("); got != 2 {
			t.Errorf("the bot set holds %d aggregates, want 2 (one per prefiltered source): %s", got, set)
		}
		if got := strings.Count(set, "GROUP BY"); got != 2 {
			t.Errorf("the bot set groups %d times, want 2 (one per prefiltered source): %s", got, set)
		}
	})
}

func TestBotSet_TheWinningVersionOfAPrefilteredKeyDecidesTheCut(t *testing.T) {
	set := botSetOf(t, "reviewer")
	t.Run("control: the cut is HAVING on the argMax by last_synced of each key", func(t *testing.T) {
		for _, want := range []string{
			"argMax(tuple(reviewer_type, reviewer), last_synced) AS winning",
			"GROUP BY repo_id, number, review_id HAVING tupleElement(winning, 1) = 'bot'",
			"argMax(tuple(author_type, author_name, author_email), last_synced) AS winning",
			"GROUP BY repo_id, number HAVING tupleElement(winning, 1) = 'bot'",
		} {
			if !strings.Contains(set, want) {
				t.Errorf("the bot set lacks %q: %s", want, set)
			}
		}
	})
	t.Run("bot -> user is not cut: no flag test on raw rows outside the key prefilter", func(t *testing.T) {
		rest := set
		for _, prefilter := range botKeyPrefilters {
			rest = strings.ReplaceAll(rest, prefilter, "")
		}
		for _, raw := range []string{"reviewer_type =", "author_type =", "reviewer_type IN", "author_type IN"} {
			if strings.Contains(rest, raw) {
				t.Errorf("the bot set tests %q outside the key prefilter: a key that went bot -> user would be cut: %s", raw, set)
			}
		}
	})
	t.Run("user -> bot is cut: the prefilter keeps every key with any bot version", func(t *testing.T) {
		for _, prefilter := range botKeyPrefilters {
			if !strings.Contains(set, prefilter) {
				t.Errorf("the bot set lacks the prefilter %q: %s", prefilter, set)
			}
			for _, narrowing := range []string{"argMax", "max(", "'user'", "LIMIT", "FINAL"} {
				if strings.Contains(prefilter, narrowing) {
					t.Errorf("the prefilter %q narrows by version (%q): a key that went user -> bot could be left out", prefilter, narrowing)
				}
			}
		}
	})
}
