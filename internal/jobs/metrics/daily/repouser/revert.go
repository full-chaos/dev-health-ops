package repouser

import (
	"regexp"
	"strings"
)

// RevertRateTier is the only tier that feeds repo_metrics_daily.revert_rate:
// a merged pull request counts as a revert when its own body says it reverts
// another pull request. A title never counts (CHAOS-9034).
const RevertRateTier = "explicit_text"

// revertBodyPattern is RE2 for both Go and ClickHouse match(). A line must
// start with one of: the GitHub revert button form, the GitLab revert form, or
// explicit pull request wording. "This reverts commit <sha>" names a commit,
// not a pull request, so it does not match.
const revertBodyPattern = `(?im)^\s*(?:reverts\s+(?:[\w.-]+/[\w.-]+)?#\d+|this\s+reverts\s+merge\s+request\s+(?:[\w.\/-]+)?!\d+|this\s+reverts\s+(?:pull\s+request|pr)\s+(?:[\w.\/-]+)?#\d+)`

// bodyTextPattern marks a body with any non-whitespace character.
const bodyTextPattern = `\S`

var (
	revertBodyRegexp = regexp.MustCompile(revertBodyPattern)
	bodyTextRegexp   = regexp.MustCompile(bodyTextPattern)
)

// ClassifyBody is the Go twin of the ClickHouse flags in pullRequestsQuery.
func ClassifyBody(body string) (hasText, revertsPR bool) {
	if strings.TrimSpace(body) == "" {
		return false, false
	}
	return bodyTextRegexp.MatchString(body), revertBodyRegexp.MatchString(body)
}
