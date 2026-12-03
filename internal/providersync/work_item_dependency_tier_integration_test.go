//go:build integration

package providersync

import (
	"encoding/json"
	"testing"
)

// CHAOS-14833 on a real ClickHouse at the migration head: a native issue-PR link row and a text row
// of one work_item_dependencies key, written in one INSERT in either order, leave the native row
// as the FINAL survivor, and the adapter's readback of that effect is exact.
func TestWorkItemDependencyNativeTierSurvivesBothOrdersIntegration(t *testing.T) {
	ctx, conn := newWorkItemEffectsConn(t)
	adapter := GitHubWorkItemDependenciesClickHouseAdapter{Conn: conn}
	orders := map[string]bool{"gh:example-org/example-repo#1": false, "gh:example-org/example-repo#2": true}
	for target, textLast := range orders {
		closing := dependencyTierRow("github_closing_reference", nil)
		text := dependencyTierRow("resolves #1", nil)
		closing.TargetWorkItemID, text.TargetWorkItemID = target, target
		rows := []githubWorkItemDependencyRow{text, closing}
		if textLast {
			rows = []githubWorkItemDependencyRow{closing, text}
		}
		effect := EffectBatch{Destination: "work_item_dependencies", Recovery: EffectReadbackRequired}
		for _, row := range rows {
			encoded, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			effect.Rows = append(effect.Rows, encoded)
		}
		identity := GitHubWorkItemEffectIdentity{
			OrgID: dependencyTierOrg, Provider: "github", Dataset: "work-items",
			Destination: "work_item_dependencies", RowCount: len(effect.Rows),
		}
		if err := adapter.WriteGitHubWorkItemEffect(ctx, identity, effect); err != nil {
			t.Fatalf("%s: write: %v", target, err)
		}
		inspection, err := adapter.InspectGitHubWorkItemEffect(ctx, identity, effect)
		if err != nil || inspection != EffectExact {
			t.Errorf("%s: readback %v err=%v, want exact", target, inspection, err)
		}
		var raw string
		if err := conn.QueryRow(ctx, `SELECT relationship_type_raw FROM work_item_dependencies FINAL
WHERE org_id = ? AND source_work_item_id = ? AND target_work_item_id = ? AND relationship_type = 'relates_to'`,
			dependencyTierOrg, closing.SourceWorkItemID, target).Scan(&raw); err != nil {
			t.Fatalf("%s: read: %v", target, err)
		}
		if raw != "github_closing_reference" {
			t.Errorf("%s (text last: %v): survivor %q, want github_closing_reference", target, textLast, raw)
		}
	}
}
