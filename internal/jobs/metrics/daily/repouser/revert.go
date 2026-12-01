package repouser

import (
	"regexp"
	"strconv"
)

// RevertRateTier is the only tier that feeds repo_metrics_daily.revert_rate:
// a merged pull request counts as a revert when its own body says it reverts
// another pull request. A title never counts (CHAOS-9034).
const RevertRateTier = "explicit_text"

// revertBodyPattern is RE2 for both Go and ClickHouse extractAll(). One line
// must start with the GitHub revert button form, the GitLab revert form, or
// explicit pull request wording, and name the target on that same line: a
// number above 0 that ends at a word boundary. Group 1 is the target number.
// "This reverts commit <sha>" names a commit, not a pull request, so it does
// not match.
const revertBodyPattern = `(?im)^[ \t]*(?:reverts[ \t]+(?:[\w.-]+/[\w.-]+)?#|this[ \t]+reverts[ \t]+merge[ \t]+request[ \t]+(?:[\w.\/-]+)?!|this[ \t]+reverts[ \t]+(?:pull[ \t]+request|pr)[ \t]+(?:[\w.\/-]+)?#)([1-9][0-9]*)\b`

// bodyTextPattern marks a body with any non-whitespace character.
const bodyTextPattern = `\S`

var (
	revertBodyRegexp = regexp.MustCompile(revertBodyPattern)
	bodyTextRegexp   = regexp.MustCompile(bodyTextPattern)
)

// ClassifyBody is the Go twin of the ClickHouse flags in pullRequestsQuery.
// A line that names the pull request's own number does not count as a revert.
func ClassifyBody(body string, number int) (hasText, revertsPR bool) {
	own := strconv.Itoa(number)
	for _, match := range revertBodyRegexp.FindAllStringSubmatch(body, -1) {
		if match[1] != own {
			revertsPR = true
			break
		}
	}
	return bodyTextRegexp.MatchString(body), revertsPR
}
