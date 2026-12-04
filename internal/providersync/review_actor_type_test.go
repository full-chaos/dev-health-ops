package providersync

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"
)

const actorTypeTestRepoID = "c7198fbc-1945-3717-05d8-eb78866b4e79"

var actorTypeTestNormalizedAt = time.Date(2026, 7, 25, 0, 0, 0, 0, time.UTC)

// rowField marshals a row as its effect payload and returns one key, so a cell reads the field the
// writer and the digest see.
func rowField(t *testing.T, row any, key string) (string, bool) {
	t.Helper()
	encoded, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(encoded, &object); err != nil {
		t.Fatal(err)
	}
	value, ok := object[key]
	if !ok {
		return "", false
	}
	text, isText := value.(string)
	if !isText {
		t.Fatalf("%s is %T, want a string", key, value)
	}
	return text, true
}

// actorTypedEffect is the effect of one row with an actor type member set, built from the row's JSON so a cell compiles
// on a build whose row type has no such field.
func actorTypedEffect(t *testing.T, destination string, row any, key, value string) EffectBatch {
	t.Helper()
	encoded, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(encoded, &object); err != nil {
		t.Fatal(err)
	}
	object[key] = value
	typed, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	effect, err := BuildEffectBatch(destination, EffectReadbackRequired, []json.RawMessage{typed})
	if err != nil {
		t.Fatal(err)
	}
	return effect
}

func TestGitHubPullRequestReviewsQuerySelectsAuthorTypename(t *testing.T) {
	query := gitHubPullRequestReviewsQuery([]int{7}, nil)
	if !strings.Contains(query, "author { __typename login }") {
		t.Fatalf("the reviews query does not select the author's __typename:\n%s", query)
	}
}

func TestNormalizeGitHubPullRequestReviewStoresReviewerType(t *testing.T) {
	cases := []struct {
		name   string
		author string
		want   string
	}{
		{"bot", `{"__typename":"Bot","login":"review-helper"}`, "bot"},
		{"user", `{"__typename":"User","login":"octocat"}`, "user"},
		{"mannequin", `{"__typename":"Mannequin","login":"old-account"}`, "other"},
		{"no typename", `{"login":"octocat"}`, ""},
		{"no author", `null`, ""},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			submitted := "2026-07-11T10:30:00Z"
			payload := gitHubReviewPayload{
				ID: "R_1", Reviewer: json.RawMessage(test.author), State: "APPROVED", SubmittedAt: &submitted,
			}
			row, err := normalizeGitHubPullRequestReview(
				oracleReviewClaim, actorTypeTestRepoID, 7, payload, actorTypeTestNormalizedAt, actorTypeTestNormalizedAt,
			)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := rowField(t, row, "reviewer_type")
			if !ok || got != test.want {
				t.Fatalf("reviewer_type = %q (present %v), want %q", got, ok, test.want)
			}
		})
	}
}

func TestNormalizeGitHubPullRequestStoresAuthorType(t *testing.T) {
	cases := []struct {
		name string
		user string
		want string
	}{
		{"bot", `{"login":"helper[bot]","type":"Bot"}`, "bot"},
		{"user", `{"login":"octocat","type":"User"}`, "user"},
		{"organization", `{"login":"octo-org","type":"Organization"}`, "other"},
		{"no type", `{"login":"octocat"}`, ""},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			row, err := normalizeGitHubPullRequest(nativeTestClaim("github", "prs"), actorTypeTestRepoID,
				gitHubPullDetailPayload{Number: 7, State: strPtr("open"), User: json.RawMessage(test.user)},
				actorTypeTestNormalizedAt,
			)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := rowField(t, row, "author_type")
			if !ok || got != test.want {
				t.Fatalf("author_type = %q (present %v), want %q", got, ok, test.want)
			}
		})
	}
}

// GitLab states no bot flag on a note author or an approver, so every GitLab review row is unknown,
// also when the merge request author is a bot.
func TestMapGitLabPullRequestReviewsReviewerTypeUnknown(t *testing.T) {
	notes := []json.RawMessage{
		json.RawMessage(`{"id":11,"system":true,"body":"approved this merge request","created_at":"2026-07-11T10:30:00Z","author":{"username":"helper-bot","bot":true}}`),
		json.RawMessage(`{"id":12,"type":"DiffNote","body":"nit","created_at":"2026-07-11T11:30:00Z","author":{"username":"reviewer-one","bot":false}}`),
	}
	approvals := map[string]any{"approved_by": []any{
		map[string]any{"user": map[string]any{"id": json.Number("21"), "username": "approver-two"}},
	}}
	rows, _, _ := mapGitLabPullRequestReviews(
		nativeTestClaim("gitlab", "pr-reviews"), actorTypeTestRepoID, 7, approvals, notes,
		nil, actorTypeTestNormalizedAt, map[string]any{"username": "author-bot", "bot": true},
	)
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want 3", len(rows))
	}
	for _, row := range rows {
		got, ok := rowField(t, row, "reviewer_type")
		if !ok || got != "" {
			t.Fatalf("%s: reviewer_type = %q (present %v), want \"\" present", row.ReviewID, got, ok)
		}
	}
}

func TestNormalizeGitLabPullRequestStoresAuthorType(t *testing.T) {
	cases := []struct {
		name   string
		author map[string]any
		want   string
	}{
		{"bot", map[string]any{"username": "helper-bot", "bot": true}, "bot"},
		{"user", map[string]any{"username": "dev-one", "bot": false}, "user"},
		{"no bot key", map[string]any{"username": "dev-one"}, ""},
		{"not a bool", map[string]any{"username": "dev-one", "bot": "true"}, ""},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			created := actorTypeTestNormalizedAt.Add(-time.Hour)
			row, err := normalizeGitLabPullRequest(nativeTestClaim("gitlab", "prs"), actorTypeTestRepoID,
				gitLabMergeRequestPayload{IID: json.Number("7"), State: "opened", Author: test.author},
				&created, nil, nil, gitLabMergeRequestReviewFetch{}, 0, actorTypeTestNormalizedAt,
			)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := rowField(t, row, "author_type")
			if !ok || got != test.want {
				t.Fatalf("author_type = %q (present %v), want %q", got, ok, test.want)
			}
		})
	}
}

// A chunk a build without the actor type prepared and a build with it prepares again keep one digest
// across the workers roll, so no effect is counted twice.
func TestEffectDigestIgnoresTheActorType(t *testing.T) {
	cases := []struct {
		destination, before, after string
	}{
		{
			"git_pull_request_reviews",
			`{"repo_id":"` + actorTypeTestRepoID + `","number":7,"review_id":"1","reviewer":"review-helper","org_id":"org-test"}`,
			`{"repo_id":"` + actorTypeTestRepoID + `","number":7,"review_id":"1","reviewer":"review-helper","org_id":"org-test","reviewer_type":"bot"}`,
		},
		{
			"git_pull_requests",
			`{"repo_id":"` + actorTypeTestRepoID + `","number":7,"author_name":"helper[bot]","org_id":"org-test","reviews_lookup_failed":true}`,
			`{"repo_id":"` + actorTypeTestRepoID + `","number":7,"author_name":"helper[bot]","org_id":"org-test","author_type":"bot","reviews_lookup_failed":true}`,
		},
		{
			// A projected row has sorted keys, so the field can be the first member.
			"git_pull_requests",
			`{"number":7,"org_id":"org-test"}`,
			`{"author_type":"bot","number":7,"org_id":"org-test"}`,
		},
	}
	for index, test := range cases {
		t.Run(test.destination+"/"+strconv.Itoa(index), func(t *testing.T) {
			before, err := BuildEffectBatch(test.destination, EffectReadbackRequired, []json.RawMessage{json.RawMessage(test.before)})
			if err != nil {
				t.Fatal(err)
			}
			after, err := BuildEffectBatch(test.destination, EffectReadbackRequired, []json.RawMessage{json.RawMessage(test.after)})
			if err != nil {
				t.Fatal(err)
			}
			if before.ContentDigest != after.ContentDigest {
				t.Fatalf("digest moves with the actor type: %s != %s", before.ContentDigest, after.ContentDigest)
			}
			if string(after.Rows[0]) != test.after {
				t.Fatalf("the stored row lost the actor type: %s", after.Rows[0])
			}
		})
	}
}

// Control: the digest still sees every other field of the same rows.
func TestEffectDigestStillSeesTheReviewer(t *testing.T) {
	one, err := BuildEffectBatch("git_pull_request_reviews", EffectReadbackRequired,
		[]json.RawMessage{json.RawMessage(`{"review_id":"1","reviewer":"a","reviewer_type":"bot"}`)})
	if err != nil {
		t.Fatal(err)
	}
	two, err := BuildEffectBatch("git_pull_request_reviews", EffectReadbackRequired,
		[]json.RawMessage{json.RawMessage(`{"review_id":"1","reviewer":"b","reviewer_type":"bot"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if one.ContentDigest == two.ContentDigest {
		t.Fatal("a different reviewer gives the same digest")
	}
}
