package devhealth_test

import "testing"

// A fresh install has no sync_run_units or worker_job_outbox when pre-install hooks run, so the build-index verb refuses
// ("does not exist") and the release fails before the migrate Job creates the baseline. The index Jobs therefore render
// on pre-upgrade only; the baseline revisions build their indexes on the empty tables of a fresh install.
func TestIndexHookJobsRenderOnPreUpgradeOnly(t *testing.T) {
	t.Parallel()

	jobs, _, refusal := renderJobs(t, "web.enabled=false", "migrations.hook.streakIndex.enabled=true",
		"migrations.hook.openUnitsIndex.enabled=true", "migrations.hook.finalizeOutboxIndex.enabled=true")
	if refusal != "" {
		t.Fatalf("render refused: %s", refusal)
	}
	for _, name := range []string{"t-dev-health-streak-index", "t-dev-health-open-units-index", "t-dev-health-finalize-outbox-index"} {
		job, ok := jobs[name]
		if !ok {
			t.Fatalf("no %s Job with the flag on", name)
		}
		annotations := job["metadata"].(map[string]any)["annotations"].(map[string]any)
		if annotations["helm.sh/hook"] != "pre-upgrade" || annotations["helm.sh/hook-weight"] != "-2" {
			t.Errorf("%s hook annotations = %v, want pre-upgrade at weight -2", name, annotations)
		}
	}
	migrate := jobs["t-dev-health-migrate"]["metadata"].(map[string]any)["annotations"].(map[string]any)
	if migrate["helm.sh/hook"] != "pre-install,pre-upgrade" {
		t.Errorf("migrate Job helm.sh/hook = %v, want pre-install,pre-upgrade", migrate["helm.sh/hook"])
	}
}
