package providersync

// The gitlab/prs request plan assumes a range for every input its Collect
// does not bound. Each constant states one range; a run past a range
// under-reserves (see TestGitLabPRsOutsideStatedDomain*).
const (
	// gitLabPRsAssumedNewerThanWindow is the number of MRs updated AFTER the
	// window that precede the in-window MRs in the updated-descending list
	// and so consume list pages before the first in-window MR is reached.
	gitLabPRsAssumedNewerThanWindow = gitLabPullRequestDefaultPerPage

	// Notes and commits of one MR are listed gitLabPullRequestDefaultPerPage
	// at a time and a page of exactly that size costs one more (empty) page,
	// so one page per MR holds below that size.
	gitLabPRsAssumedMaxNotesPerMR    = gitLabPullRequestDefaultPerPage - 1
	gitLabPRsAssumedMaxCommitsPerMR  = gitLabPullRequestDefaultPerPage - 1
	gitLabPRsAssumedNotesPagesPerMR  = 1
	gitLabPRsAssumedCommitPagesPerMR = 1
)

// gitLabPRsAssumedInWindow is the number of MRs updated inside the window;
// each costs an approvals request, the notes pages and the commit pages.
func gitLabPRsAssumedInWindow(spanDays int) int {
	return max(2, 2*spanDays)
}
