package repouser

import "testing"

type revertBodyCase struct {
	name      string
	body      string
	hasText   bool
	revertsPR bool
}

// revertBodyCorpus is shared by the Go classifier cell and the ClickHouse
// differential cell (TestPullRequestsQueryRevertFlagsMatchGoClassifier).
var revertBodyCorpus = []revertBodyCase{
	{"empty", "", false, false},
	{"spaces only", "  \n\t ", false, false},
	{"github button cross repo", "Reverts acme/app#12", true, true},
	{"github button same repo", "Reverts #12", true, true},
	{"github button lower case", "reverts acme/app#12", true, true},
	{"github button after text", "Fix the cache.\n\nReverts acme/app#12\n", true, true},
	{"github button CRLF", "Summary\r\nReverts acme/app#12\r\nMore", true, true},
	{"github button leading spaces", "   Reverts acme/app#12", true, true},
	{"gitlab form", "This reverts merge request !7", true, true},
	{"gitlab form with group", "This reverts merge request grp/proj!7", true, true},
	{"pull request wording", "This reverts pull request #5", true, true},
	{"PR wording", "This reverts PR acme/app#5", true, true},
	{"commit only", "This reverts commit abc123", true, false},
	{"mid line", "Fix that Reverts acme/app#12", true, false},
	{"no number", "Reverts acme/app", true, false},
	{"title style only", "Revert the retry change", true, false},
	{"plain text", "Adds a retry to checkout.", true, false},
	{"unicode space only", "\xc2\xa0", true, false},
	{"unicode space before keyword", "\xc2\xa0Reverts #12", true, false},
}

func TestClassifyBodyMatchesTheOwnerRule(t *testing.T) {
	for _, c := range revertBodyCorpus {
		hasText, revertsPR := ClassifyBody(c.body)
		if hasText != c.hasText || revertsPR != c.revertsPR {
			t.Errorf("%s: ClassifyBody = %v, %v; want %v, %v", c.name, hasText, revertsPR, c.hasText, c.revertsPR)
		}
	}
}
