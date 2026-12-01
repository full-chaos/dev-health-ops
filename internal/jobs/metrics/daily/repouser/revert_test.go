package repouser

import "testing"

type revertBodyCase struct {
	name      string
	number    int // the pull request's own number; 0 = index + 1
	body      string
	hasText   bool
	revertsPR bool
}

// revertBodyCorpus is shared by the Go classifier cell and the ClickHouse
// differential cell (TestPullRequestsQueryRevertFlagsMatchGoClassifier).
var revertBodyCorpus = []revertBodyCase{
	{"empty", 0, "", false, false},
	{"spaces only", 0, "  \n\t ", false, false},
	{"github button cross repo", 0, "Reverts acme/app#12", true, true},
	{"github button same repo", 0, "Reverts #12", true, true},
	{"github button lower case", 0, "reverts acme/app#12", true, true},
	{"github button after text", 0, "Fix the cache.\n\nReverts acme/app#12\n", true, true},
	{"github button CRLF", 0, "Summary\r\nReverts acme/app#12\r\nMore", true, true},
	{"github button leading spaces", 0, "   Reverts acme/app#12", true, true},
	{"gitlab form", 0, "This reverts merge request !7", true, true},
	{"gitlab form with group", 0, "This reverts merge request grp/proj!7", true, true},
	{"pull request wording", 0, "This reverts pull request #5", true, true},
	{"PR wording", 0, "This reverts PR acme/app#5", true, true},
	{"commit only", 0, "This reverts commit abc123", true, false},
	{"mid line", 0, "Fix that Reverts acme/app#12", true, false},
	{"no number", 0, "Reverts acme/app", true, false},
	{"title style only", 0, "Revert the retry change", true, false},
	{"plain text", 0, "Adds a retry to checkout.", true, false},
	{"unicode space only", 0, "\xc2\xa0", true, false},
	{"unicode space before keyword", 0, "\xc2\xa0Reverts #12", true, false},
	{"tab indent", 0, "\tReverts #12", true, true},
	{"number then period", 0, "Reverts acme/app#12.", true, true},
	{"line break after keyword", 0, "Reverts\nacme/app#12 is a follow-up.", true, false},
	{"line break after keyword CRLF", 0, "This reverts merge request\r\n!7", true, false},
	{"line break before number", 0, "Reverts acme/app\n#12", true, false},
	{"number then letters", 0, "This reverts PR #12abc", true, false},
	{"gitlab number then letters", 0, "This reverts merge request !7draft", true, false},
	{"zero target qualified", 0, "Reverts acme/app#0", true, false},
	{"zero target local", 0, "Reverts #0", true, false},
	{"self revert local", 42, "This reverts PR #42", true, false},
	{"self revert qualified", 43, "Reverts acme/app#43", true, false},
	{"self revert then other", 44, "Reverts #44\nReverts #12", true, true},
}

func corpusNumber(i int, c revertBodyCase) int {
	if c.number != 0 {
		return c.number
	}
	return i + 1
}

func TestClassifyBodyMatchesTheOwnerRule(t *testing.T) {
	for i, c := range revertBodyCorpus {
		hasText, revertsPR := ClassifyBody(c.body, corpusNumber(i, c))
		if hasText != c.hasText || revertsPR != c.revertsPR {
			t.Errorf("%s: ClassifyBody = %v, %v; want %v, %v", c.name, hasText, revertsPR, c.hasText, c.revertsPR)
		}
	}
}
