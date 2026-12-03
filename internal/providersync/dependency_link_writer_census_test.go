package providersync

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/issueprlinks"
)

// Every raw kind that issueprlinks admits as a provider-attached PR<->issue link needs a recorded relation_writer, so a
// reader that ends a link when its writer re-reads without it never ends a link another side writes. A kind with no
// recorded writer is listed in unrecordedWriterKinds with the ticket that owns it; a new kind in neither place fails.
var recordedWriterKinds = map[string]string{
	"jira_dev_status":          workitemmetrics.RelationWriterTarget,
	"linear_attachment":        workitemmetrics.RelationWriterTarget,
	"github_closing_reference": workitemmetrics.RelationWriterSource,
}

var unrecordedWriterKinds = map[string]string{
	"gitlab_closing_reference": "CHAOS-10166",
}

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
	return map[string][]githubWorkItemDependencyRow{
		"jira_dev_status":          extractJiraDevStatusDependencies(claim, "jira:OPS-1", jiraPayload, at),
		"linear_attachment":        normalizeLinearDependencies(claim, linearPayload, "linear:ENG-1", at),
		"github_closing_reference": githubRows,
	}
}

func TestDependencyLinkKindsRecordTheirWriter(t *testing.T) {
	rowsByKind := dependencyLinkRowsByKind(t)
	for _, admission := range issueprlinks.DefaultAdmissions {
		kind := admission.RelationshipTypeRaw
		_, recorded := recordedWriterKinds[kind]
		_, known := unrecordedWriterKinds[kind]
		if !recorded && !known {
			t.Errorf("kind %s is admitted by issueprlinks and has no recorded relation_writer and no owning ticket", kind)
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
		if row.RelationWriter == nil || *row.RelationWriter != want {
			t.Errorf("%s: relation_writer = %v, want %q", kind, row.RelationWriter, want)
		}
	}
}
