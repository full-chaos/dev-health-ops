//go:build integration

package chmigrate_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// CHAOS-9580: a scoped linked-item read filters work_items by project_id, which is not in the sort key. The project_id
// index is in the plan and the read selects fewer granules than the organization holds.
func TestMigration176WorkItemsProjectIDIndexSkipsGranules(t *testing.T) {
	ctx := context.Background()
	scratch := scratchDatabase(t)
	conn := openDatabase(t, scratch.URI, "")
	db, _, err := chmigrate.NewConnDB(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chmigrate.Upgrade(ctx, db, baseline, chain); err != nil {
		t.Fatalf("real chain: %v", err)
	}
	groupsExec(ctx, t, conn, `INSERT INTO work_items (org_id, repo_id, work_item_id, provider, project_id, last_synced)
SELECT 'org-9580', toUUID('00000000-0000-4000-8000-000000009580'), concat('WI-', leftPad(toString(number), 6, '0')), 'jira', concat('PRJ-', toString(intDiv(number, 500))), toDateTime64('2026-09-01 00:00:00', 3, 'UTC')
FROM numbers(80000)`)
	groupsExec(ctx, t, conn, "OPTIMIZE TABLE work_items FINAL")
	rows, err := conn.Query(ctx, "EXPLAIN indexes = 1 SELECT count() FROM work_items WHERE org_id = 'org-9580' AND project_id IN ('PRJ-150')")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, strings.TrimSpace(line))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	selected, total := -1, -1
	for i, line := range plan {
		if strings.HasPrefix(line, "Name: ") && strings.Contains(line, "project_id") {
			for _, next := range plan[i+1:] {
				if _, err := fmt.Sscanf(next, "Granules: %d/%d", &selected, &total); err == nil {
					break
				}
			}
			break
		}
	}
	if selected < 0 || total <= 1 || selected >= total {
		t.Fatalf("the work_items project_id index selected %d of %d granules, want fewer than all (and the index in the plan):\n%s", selected, total, strings.Join(plan, "\n"))
	}
	t.Logf("work_items project_id index: %d of %d granules", selected, total)
}
