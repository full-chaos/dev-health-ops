package providersync

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/issueprlinks"
)

// Every raw kind that issueprlinks admits as a provider-attached PR<->issue link needs a recorded writer: the items
// whose sync writes the row, as the reader (BlockingRelation.RelationWritersOf) resolves them, from the stored
// relation_writer or else from the row. A kind with no recorded writer is listed in unrecordedWriterKinds with the
// ticket that owns it; a new kind in neither place fails.
type recordedWriter struct{ source, target bool }

var recordedWriterKinds = map[string]recordedWriter{
	"jira_dev_status":          {source: false, target: true},
	"linear_attachment":        {source: false, target: true},
	"github_closing_reference": {source: true, target: false},
	"gitlab_closing_reference": {source: false, target: true},
	// Not an issueprlinks admission: a Linear key read from a trusted bot comment. The row target is an extkey, which
	// only the source (the GitHub item holding the comment) writes.
	"github_comment_linear_url": {source: true, target: false},
}

var unrecordedWriterKinds = map[string]string{}

func dependencyLinkRowsByKind(t *testing.T) map[string][]githubWorkItemDependencyRow {
	t.Helper()
	at := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	claim := githubWorkItemOracleClaim()

	jiraPayload := jiraDevStatusPayload{}
	if err := json.Unmarshal([]byte(`{"detail":[{"pullRequests":[{"url":"https://github.com/acme/api/pull/7"}]}]}`), &jiraPayload); err != nil {
		t.Fatal(err)
	}
	var linearPayload linearWorkItemPayload
	linearPayload.Attachments.Nodes = []linearAttachmentPayload{{ID: "a1", URL: "https://github.com/acme/api/pull/8", SourceType: "github"}}
	node, _ := json.Marshal(map[string]any{"number": 9, "repository": map[string]string{"nameWithOwner": "acme/api"}})
	githubRows, err := extractGitHubClosingIssueReferences(claim, sameGitHubRepoNames("acme/api"), "ghpr:acme/api#10", []json.RawMessage{node}, at)
	if err != nil {
		t.Fatal(err)
	}
	var closingMRs []gitlabClosingMergeRequestPayload
	if err := json.Unmarshal([]byte(`[{"iid":9,"references":{"full":"acme/api!9"}}]`), &closingMRs); err != nil {
		t.Fatal(err)
	}
	commentRows, err := extractGitHubWorkItemDependencies(claim, "gh:acme/api#11", "acme/api", "", "",
		[]json.RawMessage{json.RawMessage(`{"id":1,"body":"Linked: https://linear.app/acme/issue/ENG-99/task","created_at":"2026-08-03T08:00:00Z","user":{"login":"linear[bot]"}}`)},
		githubIssueCommentRoute, at)
	if err != nil {
		t.Fatal(err)
	}
	return map[string][]githubWorkItemDependencyRow{
		"gitlab_closing_reference":  normalizeGitLabClosingMergeRequests(claim, "gitlab:acme/api#42", closingMRs, at),
		"github_comment_linear_url": commentRows,
		"jira_dev_status":           extractJiraDevStatusDependencies(claim, "jira:OPS-1", jiraPayload, at),
		"linear_attachment":         normalizeLinearDependencies(claim, linearPayload, "linear:ENG-1", at),
		"github_closing_reference":  githubRows,
	}
}

func TestDependencyLinkKindsRecordTheirWriter(t *testing.T) {
	rowsByKind := dependencyLinkRowsByKind(t)
	for _, admission := range issueprlinks.DefaultAdmissions {
		kind := admission.RelationshipTypeRaw
		_, recorded := recordedWriterKinds[kind]
		_, known := unrecordedWriterKinds[kind]
		if !recorded && !known {
			t.Errorf("kind %s is admitted by issueprlinks and has no recorded writer and no owning ticket", kind)
		}
	}
	for kind, want := range recordedWriterKinds {
		rows := rowsByKind[kind]
		if len(rows) != 1 {
			t.Errorf("%s: want one row from the producer, got %d", kind, len(rows))
			continue
		}
		row := rows[0]
		if row.RelationshipTypeRaw != kind {
			t.Errorf("%s: producer wrote raw kind %q", kind, row.RelationshipTypeRaw)
		}
		relation := workitemmetrics.BlockingRelation{
			SourceID: row.SourceWorkItemID, TargetID: row.TargetWorkItemID, Raw: row.RelationshipTypeRaw, Writer: row.RelationWriter,
		}
		source, target := relation.RelationWritersOf()
		if source != want.source || target != want.target {
			t.Errorf("%s: writers = source %v target %v, want source %v target %v", kind, source, target, want.source, want.target)
		}
	}
}
