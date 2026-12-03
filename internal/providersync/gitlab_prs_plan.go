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

// gitLabPRsRESTUnits is the REST_CORE reservation for the merge_requests
// family without the per-MR commit listing: the project fetch, the list pages
// covering the newer-than-window MRs, the in-window MRs and the one older MR
// that ends the listing, and per in-window MR one approvals request plus its
// notes pages.
func gitLabPRsRESTUnits(spanDays int) int {
	inWindow := gitLabPRsAssumedInWindow(spanDays)
	perPage := gitLabPullRequestDefaultPerPage
	listPages := max(1, (gitLabPRsAssumedNewerThanWindow+inWindow+1+perPage-1)/perPage)
	return 1 + listPages + inWindow*(1+gitLabPRsAssumedNotesPagesPerMR)
}

// gitLabPRsCommitFanOutUnits is the per-MR GET /merge_requests/:iid/commits
// listing (gitlab_pr_commit_links.go): the commit pages of each in-window MR.
func gitLabPRsCommitFanOutUnits(spanDays int) int {
	return gitLabPRsAssumedInWindow(spanDays) * gitLabPRsAssumedCommitPagesPerMR
}
