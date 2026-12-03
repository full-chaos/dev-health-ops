//go:build integration

package daily

// CHAOS-13902 option (b): a manual daily run started with --exclude-family testops_test leaves the stored rows of
// testops_test_metrics_daily as they are. Its partition pass does not compute testops_test (the family's retirement of a stored
// repository-day with no record now, W1), and its finalize and a finalize redrive do not supersede the table's keys of a
// repository that is gone (W2). The control arm is the same run without the flag: the key is retired, so the cell is seen to bite.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/teamkeytables"
)

// excludeCellStored is what the cell compares: the rows of the key without FINAL (a new version or a row of zeros adds one),
// the FINAL row as served, its computed_at, and whether the key is live (teamkeytables LiveHaving).
type excludeCellStored struct {
	rows       uint64
	final      string
	computedAt time.Time
	live       uint64
}

func (stored excludeCellStored) same(other excludeCellStored) bool {
	return stored.rows == other.rows && stored.final == other.final && stored.computedAt.Equal(other.computedAt) && stored.live == other.live
}

func readExcludeCellStored(t *testing.T, stack attemptsStack, org string, repo uuid.UUID, day time.Time) excludeCellStored {
	t.Helper()
	var read excludeCellStored
	if err := stack.conn.QueryRow(stack.ctx, `SELECT toUInt64(count()) FROM testops_test_metrics_daily WHERE org_id = ? AND repo_id = ? AND day = ?`,
		org, repo, day).Scan(&read.rows); err != nil {
		t.Fatal(err)
	}
	if err := stack.conn.QueryRow(stack.ctx, `SELECT ifNull(any(toString(tuple(*))), '<none>'), max(computed_at) FROM testops_test_metrics_daily FINAL
WHERE org_id = ? AND repo_id = ? AND day = ?`, org, repo, day).Scan(&read.final, &read.computedAt); err != nil {
		t.Fatal(err)
	}
	if err := stack.conn.QueryRow(stack.ctx, `SELECT toUInt64(count()) FROM (SELECT repo_id FROM testops_test_metrics_daily
WHERE org_id = ? AND repo_id = ? AND day = ? GROUP BY repo_id HAVING `+teamkeytables.TestopsTestMetricsDaily.LiveHaving("")+`)`,
		org, repo, day).Scan(&read.live); err != nil {
		t.Fatal(err)
	}
	return read
}

func TestAnExcludeTestopsTestRunLeavesTheStoredTestRowsUntouched(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	env := startRetiredStack(t, ctx)
	stack := env.stack
	day := retiredDay()
	planted := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	for _, arm := range []struct {
		name, generation string
		untouched        bool
	}{
		{"control-no-flag", "manual-daily:00000000000000c1", false},
		{"exclude-testops-test", excludeTestopsTestGenerationShape, true},
	} {
		t.Run(arm.name, func(t *testing.T) {
			org := uuid.NewString()
			repo := uuid.New()
			// A stored live repository-day whose raw rows are gone: the org holds no suite and no repository now.
			if err := stack.conn.Exec(stack.ctx, `INSERT INTO testops_test_metrics_daily (repo_id, day, org_id, computed_at) VALUES (?, ?, ?, ?)`,
				repo, day, org, planted); err != nil {
				t.Fatal(err)
			}
			before := readExcludeCellStored(t, stack, org, repo, day)
			if before.rows != 1 || before.live != 1 {
				t.Fatalf("the planted row reads %+v, want 1 row, live", before)
			}
			run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, Generation: arm.generation, FullOrg: true}
			time.Sleep(1100 * time.Millisecond)

			// The partition pass (W1): a run that computes testops_test retires the key (no record of the day now).
			tests, err := NewTestopsTestExecutor(stack.conn)
			if err != nil {
				t.Fatal(err)
			}
			handler := terminalPartitionHandler(t, terminalPartitionStore())
			if err := handler.SetNativeFamilies(map[string]NativeFamilyExecutor{"testops_test": tests}); err != nil {
				t.Fatal(err)
			}
			partition := Partition{ID: uuid.NewString(), RunID: run.ID, RepoIDs: []RepositoryID{RepositoryID(repo.String())}}
			if err := handler.computeNativeFamilies(stack.ctx, run, partition); err != nil {
				t.Fatalf("partition pass: %v", err)
			}

			// The finalize (W2), then a finalize redrive (the redrive appends to the stored generation): the repository is in no
			// partition of the whole-organization run and the organization holds none now, so a run that owns testops_test
			// supersedes the key.
			retractor, err := NewRunStaleKeyRetractor(stack.conn)
			if err != nil {
				t.Fatal(err)
			}
			retractor.presentRepositories = func(context.Context, string) ([]RepositoryID, error) { return nil, nil }
			for _, generation := range []string{arm.generation, arm.generation + "#finalize-redrive:range-nonce-13902"} {
				finalize := run
				finalize.Generation = generation
				finalize.DiscoveredRepoIDs = nil
				if _, err := retractor.RetractStaleKeys(stack.ctx, finalize); err != nil {
					t.Fatalf("finalize of %s: %v", generation, err)
				}
			}

			after := readExcludeCellStored(t, stack, org, repo, day)
			t.Logf("%s: before %+v, after %+v", arm.name, before, after)
			if arm.untouched {
				if !after.same(before) {
					t.Errorf("EXCLUDE ARM: the stored testops_test_metrics_daily row changed: before %+v, after %+v; want the same rows without FINAL, the same FINAL row and computed_at, still live",
						before, after)
				}
				return
			}
			if after.live != 0 || after.rows <= before.rows {
				t.Errorf("CONTROL ARM (no flag): the key was not retired: before %+v, after %+v; want a new row and the key not live", before, after)
			}
		})
	}
}

// The other families of a run that excludes testops_test write what a run without the flag writes: testops_risk scores its own
// read of the record when testops_test is not computed in the pass (testopsTestMetricShare).
func TestAnExcludeTestopsTestRunWritesTheSameRiskRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	env := startRetiredStack(t, ctx)
	stack := env.stack
	day := retiredDay()
	served := map[bool]string{}
	for _, exclude := range []bool{false, true} {
		org := "org-chaos13902-xt-" + uuid.NewString()[:8]
		cell := windowCell{t: t, stack: stack}
		cell.failingRun(org, windowRunR, day, 7)
		var repo string
		if err := stack.conn.QueryRow(stack.ctx, `SELECT toString(any(repo_id)) FROM test_suite_results WHERE org_id = ?`, org).Scan(&repo); err != nil {
			t.Fatal(err)
		}
		generation := "manual-daily:00000000000000c1"
		if exclude {
			generation = excludeTestopsTestGenerationShape
		}
		run := Run{ID: uuid.NewString(), OrganizationID: org, TargetDay: day, Generation: generation}
		tests, err := NewTestopsTestExecutor(stack.conn)
		if err != nil {
			t.Fatal(err)
		}
		risk, err := NewTestopsRiskExecutor(stack.conn)
		if err != nil {
			t.Fatal(err)
		}
		handler := terminalPartitionHandler(t, terminalPartitionStore())
		if err := handler.SetNativeFamilies(map[string]NativeFamilyExecutor{"testops_test": tests, "testops_risk": risk}); err != nil {
			t.Fatal(err)
		}
		if err := handler.computeNativeFamilies(stack.ctx, run, Partition{ID: uuid.NewString(), RunID: run.ID, RepoIDs: []RepositoryID{RepositoryID(repo)}}); err != nil {
			t.Fatalf("exclude=%t: partition pass: %v", exclude, err)
		}
		var parts []string
		for _, table := range []string{"testops_release_confidence", "testops_quality_drag", "testops_pipeline_stability"} {
			var row string
			if err := stack.conn.QueryRow(stack.ctx, `SELECT ifNull(any(toString(tuple(* EXCEPT (repo_id, org_id, computed_at)))), '<none>')
FROM `+table+` FINAL WHERE org_id = ? AND day = ?`, org, day).Scan(&row); err != nil {
				t.Fatal(err)
			}
			parts = append(parts, table+"="+row)
		}
		served[exclude] = fmt.Sprint(parts)
		var testRows uint64
		if err := stack.conn.QueryRow(stack.ctx, `SELECT toUInt64(count()) FROM testops_test_metrics_daily WHERE org_id = ?`, org).Scan(&testRows); err != nil {
			t.Fatal(err)
		}
		if exclude && testRows != 0 {
			t.Errorf("EXCLUDE ARM: the run wrote %d testops_test_metrics_daily rows, want 0", testRows)
		}
		if !exclude && testRows == 0 {
			t.Errorf("CONTROL ARM: the run wrote no testops_test_metrics_daily row")
		}
	}
	t.Logf("risk rows: control %s, exclude %s", served[false], served[true])
	if served[false] != served[true] || served[false] == "" {
		t.Errorf("the risk rows differ: control %s, exclude %s", served[false], served[true])
	}
}
