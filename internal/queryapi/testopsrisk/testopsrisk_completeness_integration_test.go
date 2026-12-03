//go:build integration

package testopsrisk

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// releaseConfidencePartial and releaseConfidenceUnknownFactors come from the latest day with a release confidence: a factor is
// unknown when any live repo row of that day holds JSON null or no key for it. A measured 0 is known.
func TestRealClickHouse_TestopsRiskReleaseConfidenceCompleteness(t *testing.T) {
	ctx, conn, client := startStore(t)
	const at = "2026-01-01 02:00:00"
	known := func(coverage string) string {
		return fmt.Sprintf(`{"pipeline_success_rate": 0.9, "test_pass_rate": 0.8, "coverage_pct": %s, "flake_rate": 0.01}`, coverage)
	}
	exec(t, ctx, conn, `SYSTEM STOP MERGES testops_release_confidence`)
	conf(t, ctx, conn, "org-1", rA, "2026-01-01", 0.8, known("70.0"), at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-02", 0.7, known("null"), at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-03", 0.7, known("0.0"), at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-04", 0.7, `{"pipeline_success_rate": 0.9, "test_pass_rate": 0.8, "flake_rate": 0.01}`, at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-05", 0.5, `{"pipeline_success_rate": null, "test_pass_rate": 0.8, "coverage_pct": 70.0, "flake_rate": null}`, at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-06", 0.8, known("70.0"), at)
	conf(t, ctx, conn, "org-1", rB, "2026-01-06", 0.6, `{"pipeline_success_rate": 0.9, "test_pass_rate": null, "coverage_pct": 70.0, "flake_rate": 0.01}`, at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-07", 0.7, known("null"), at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-07", 0.7, known("70.0"), "2026-01-01 03:00:00")
	conf(t, ctx, conn, "org-1", rA, "2026-01-08", 0.8, known("70.0"), at)
	conf(t, ctx, conn, "org-1", rB, "2026-01-08", 0.6, known("null"), at)
	exec(t, ctx, conn, `INSERT INTO testops_release_confidence (repo_id, day, org_id, computed_at, retracted) SELECT '%s', '2026-01-08', 'org-1', '2026-01-02 03:00:00', 1`, rB)
	conf(t, ctx, conn, "org-1", rA, "2026-01-10", 0.8, known("null"), at)
	conf(t, ctx, conn, "org-1", rA, "2026-01-11", 0.8, known("70.0"), at)

	cells := []struct {
		name, start, end string
		partial          bool
		unknown          []string
	}{
		{"C1 all known", "2026-01-01", "2026-01-01", false, []string{}},
		{"C2 coverage JSON null", "2026-01-02", "2026-01-02", true, []string{"coverage"}},
		{"C3 measured zero coverage", "2026-01-03", "2026-01-03", false, []string{}},
		{"C4 coverage key missing", "2026-01-04", "2026-01-04", true, []string{"coverage"}},
		{"C5 pipeline and flake null", "2026-01-05", "2026-01-05", true, []string{"flake", "pipeline"}},
		{"C6 one repo tests unknown", "2026-01-06", "2026-01-06", true, []string{"tests"}},
		{"C7 tie, kept row known", "2026-01-07", "2026-01-07", false, []string{}},
		{"C8 retired unknown row", "2026-01-08", "2026-01-08", false, []string{}},
		{"C9 earlier day unknown, latest known", "2026-01-10", "2026-01-11", false, []string{}},
		{"C10 no rows", "2026-01-09", "2026-01-09", false, []string{}},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			got, err := Resolve(ctx, client, "org-1", model.TestOpsRiskInput{StartDate: date(c.start), EndDate: date(c.end)}, false)
			if err != nil {
				t.Fatal(err)
			}
			partial, unknown := completenessOf(t, got)
			if partial != c.partial {
				t.Errorf("releaseConfidencePartial %v, want %v", partial, c.partial)
			}
			if f := factorsOf(unknown); !reflect.DeepEqual(f, c.unknown) {
				t.Errorf("releaseConfidenceUnknownFactors %v, want %v", f, c.unknown)
			}
		})
	}
}
