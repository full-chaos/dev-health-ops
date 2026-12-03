package providersync

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/issueprlinks"
)

// dependencyCaptureConn records the rows the dependency adapter appends to its one INSERT.
type dependencyCaptureConn struct {
	driver.Conn
	batch *dependencyCaptureBatch
}

func (conn *dependencyCaptureConn) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	conn.batch = &dependencyCaptureBatch{}
	return conn.batch, nil
}

type dependencyCaptureBatch struct {
	driver.Batch
	rows [][]any
}

func (batch *dependencyCaptureBatch) Append(values ...any) error {
	batch.rows = append(batch.rows, values)
	return nil
}
func (batch *dependencyCaptureBatch) Send() error  { return nil }
func (batch *dependencyCaptureBatch) Abort() error { return nil }

const dependencyTierOrg = "f1c7e000-0000-4000-8000-0000000000aa"

func dependencyTierRow(raw string, writer *string) githubWorkItemDependencyRow {
	return githubWorkItemDependencyRow{
		SourceWorkItemID: "ghpr:example-org/example-repo#4", TargetWorkItemID: "gh:example-org/example-repo#1",
		RelationshipType: "relates_to", RelationshipTypeRaw: raw, RelationshipSemanticsVersion: "canonical-blocks.v2",
		LastSynced: time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC), OrgID: dependencyTierOrg, RelationWriter: writer,
	}
}

// writeDependencyRowsInOrder hands the adapter one effect whose rows are in exactly the given order
// (BuildEffectBatch would sort them) and returns the raw kinds of the rows it inserted.
func writeDependencyRowsInOrder(t *testing.T, rows ...githubWorkItemDependencyRow) []string {
	t.Helper()
	effect := EffectBatch{Destination: "work_item_dependencies", Recovery: EffectReadbackRequired}
	for _, row := range rows {
		encoded, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		effect.Rows = append(effect.Rows, encoded)
	}
	return writeDependencyEffect(t, effect)
}

func writeDependencyEffect(t *testing.T, effect EffectBatch) []string {
	t.Helper()
	conn := &dependencyCaptureConn{}
	identity := GitHubWorkItemEffectIdentity{
		OrgID: dependencyTierOrg, Provider: "github", Dataset: "work-items",
		Destination: "work_item_dependencies", RowCount: len(effect.Rows),
	}
	if err := (GitHubWorkItemDependenciesClickHouseAdapter{Conn: conn}).WriteGitHubWorkItemEffect(context.Background(), identity, effect); err != nil {
		t.Fatalf("write: %v", err)
	}
	if conn.batch == nil {
		t.Fatal("the adapter prepared no INSERT")
	}
	raws := make([]string, 0, len(conn.batch.rows))
	for _, values := range conn.batch.rows {
		raws = append(raws, values[3].(string))
	}
	return raws
}

// CHAOS-14833: rows of one work_item_dependencies key share last_synced, so the one the adapter
// inserts is the survivor. A native issue-PR link row must win over a text row in either batch
// order; between two rows of one tier the last row of the batch wins, as before.
func TestWorkItemDependencyWriteKeepsTheNativeTierInBothOrders(t *testing.T) {
	source := "source"
	closing := dependencyTierRow("github_closing_reference", nil)
	closingWithWriter := dependencyTierRow("github_closing_reference", &source)
	resolves := dependencyTierRow("resolves #1", nil)
	fixes := dependencyTierRow("fixes #1", nil)
	linear := dependencyTierRow("linear_attachment", nil)
	jira := dependencyTierRow("jira_dev_status", nil)
	closes := dependencyTierRow("closes #1", nil)
	cases := []struct {
		name string
		rows []githubWorkItemDependencyRow
		want string
	}{
		{"native then text (resolves)", []githubWorkItemDependencyRow{closing, resolves}, "github_closing_reference"},
		{"text (resolves) then native", []githubWorkItemDependencyRow{resolves, closing}, "github_closing_reference"},
		{"native with writer then text (fixes)", []githubWorkItemDependencyRow{closingWithWriter, fixes}, "github_closing_reference"},
		{"text (fixes) then native with writer", []githubWorkItemDependencyRow{fixes, closingWithWriter}, "github_closing_reference"},
		{"two native kinds: the last wins", []githubWorkItemDependencyRow{linear, jira}, "jira_dev_status"},
		{"two native kinds reversed: the last wins", []githubWorkItemDependencyRow{jira, linear}, "linear_attachment"},
		{"two text rows: the last wins", []githubWorkItemDependencyRow{fixes, closes}, "closes #1"},
		{"two text rows reversed: the last wins", []githubWorkItemDependencyRow{closes, fixes}, "fixes #1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := writeDependencyRowsInOrder(t, tc.rows...)
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("inserted %q, want only %q", got, tc.want)
			}
		})
	}
}

// The production order: the prepared-route projection re-encodes each row with its keys sorted and
// BuildEffectBatch sorts the rows by their bytes, so the batch order is the byte order of that JSON.
func TestWorkItemDependencyProjectionKeepsTheNativeTier(t *testing.T) {
	source := "source"
	shapes := map[string][]githubWorkItemDependencyRow{
		"resolves text, closing without writer": {dependencyTierRow("github_closing_reference", nil), dependencyTierRow("resolves #1", nil)},
		"fixes text, closing with writer":       {dependencyTierRow("fixes #1", nil), dependencyTierRow("github_closing_reference", &source)},
	}
	for name, rows := range shapes {
		t.Run(name, func(t *testing.T) {
			effect, err := effectBatchFromValues("work_item_dependencies", EffectReadbackRequired, rows)
			if err != nil {
				t.Fatal(err)
			}
			projected, err := projectPreparedRouteEffects("github", []EffectBatch{effect})
			if err != nil {
				t.Fatal(err)
			}
			got := writeDependencyEffect(t, projected[0])
			if len(got) != 1 || got[0] != "github_closing_reference" {
				t.Fatalf("inserted %q, want only github_closing_reference", got)
			}
		})
	}
}

// The native tier of the dependency writer is exactly the set of raw kinds the issue-PR link
// producer admits as native (issueprlinks.DefaultAdmissions): a kind added there without this
// list would lose to a text row of its key.
func TestNativeIssuePRLinkRawKindsAreTheAdmissions(t *testing.T) {
	admitted := map[string]struct{}{}
	for _, admission := range issueprlinks.DefaultAdmissions {
		admitted[admission.RelationshipTypeRaw] = struct{}{}
	}
	if len(admitted) != len(nativeIssuePRLinkRawKinds) {
		t.Fatalf("native raw kinds %v, admissions %v", nativeIssuePRLinkRawKinds, admitted)
	}
	for raw := range admitted {
		if _, ok := nativeIssuePRLinkRawKinds[raw]; !ok {
			t.Errorf("admission %q is not in nativeIssuePRLinkRawKinds", raw)
		}
	}
}
